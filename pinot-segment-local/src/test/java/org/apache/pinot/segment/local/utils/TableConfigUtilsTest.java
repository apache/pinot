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

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.base.Throwables;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;
import org.apache.pinot.common.tier.TierFactory;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.segment.local.utils.TableConfigUtils.ValidationType;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.Constants;
import org.apache.pinot.segment.spi.index.FieldIndexConfigs;
import org.apache.pinot.segment.spi.index.FieldIndexConfigsUtil;
import org.apache.pinot.segment.spi.index.ForwardIndexConfig;
import org.apache.pinot.segment.spi.index.IndexService;
import org.apache.pinot.segment.spi.index.IndexType;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.segment.spi.index.startree.AggregationFunctionColumnPair;
import org.apache.pinot.spi.config.ConfigUtils;
import org.apache.pinot.spi.config.table.BloomFilterConfig;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.config.table.DedupConfig;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.FieldConfig.CompressionCodec;
import org.apache.pinot.spi.config.table.HashFunction;
import org.apache.pinot.spi.config.table.IndexingConfig;
import org.apache.pinot.spi.config.table.QuotaConfig;
import org.apache.pinot.spi.config.table.QuotaEnforcementMode;
import org.apache.pinot.spi.config.table.ReplicaGroupStrategyConfig;
import org.apache.pinot.spi.config.table.RoutingConfig;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.SegmentsValidationAndRetentionConfig;
import org.apache.pinot.spi.config.table.StarTreeAggregationConfig;
import org.apache.pinot.spi.config.table.StarTreeIndexConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableCustomConfig;
import org.apache.pinot.spi.config.table.TableTaskConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TagOverrideConfig;
import org.apache.pinot.spi.config.table.TenantConfig;
import org.apache.pinot.spi.config.table.TierConfig;
import org.apache.pinot.spi.config.table.TimestampConfig;
import org.apache.pinot.spi.config.table.TimestampIndexGranularity;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.assignment.InstanceAssignmentConfig;
import org.apache.pinot.spi.config.table.assignment.InstancePartitionsType;
import org.apache.pinot.spi.config.table.assignment.InstanceReplicaGroupPartitionConfig;
import org.apache.pinot.spi.config.table.assignment.InstanceTagPoolConfig;
import org.apache.pinot.spi.config.table.assignment.SegmentAssignmentConfig;
import org.apache.pinot.spi.config.table.ingestion.AggregationConfig;
import org.apache.pinot.spi.config.table.ingestion.BatchIngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.ComplexTypeConfig;
import org.apache.pinot.spi.config.table.ingestion.EnrichmentConfig;
import org.apache.pinot.spi.config.table.ingestion.FilterConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.ParallelSegmentConsumptionPolicy;
import org.apache.pinot.spi.config.table.ingestion.SourceFieldConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.TransformConfig;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.MetricFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.ingestion.batch.BatchConfigProperties;
import org.apache.pinot.spi.stream.PartitionGroupConsumer;
import org.apache.pinot.spi.stream.PartitionGroupConsumptionStatus;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamConfigProperties;
import org.apache.pinot.spi.stream.StreamConsumerFactory;
import org.apache.pinot.spi.stream.StreamMessageDecoder;
import org.apache.pinot.spi.stream.StreamMetadataProvider;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Segment.AssignmentStrategy;
import org.apache.pinot.spi.utils.ConsumingSegmentConsistencyModeListener;
import org.apache.pinot.spi.utils.Enablement;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.PinotDataType;
import org.apache.pinot.spi.utils.PinotMd5Mode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


public class TableConfigUtilsTest {
  private static final String TABLE_NAME = "testTable";
  private static final String TIME_COLUMN = "timeColumn";
  private static final String PARTITION_COLUMN = "partitionColumn";

  private static final RoutingConfig STRICT_REPLICA_ROUTING_CONFIG =
      new RoutingConfig(null, null, RoutingConfig.STRICT_REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, false);

  @Test
  public void validateTimeColumnValidationConfig() {
    // REALTIME table

    // null timeColumnName and schema
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).build();
    try {
      TableConfigUtils.validate(tableConfig, null);
      fail("Should fail for null timeColumnName and null schema in REALTIME table");
    } catch (IllegalArgumentException e) {
      // expected
    }

    // null schema only
    tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      TableConfigUtils.validate(tableConfig, null);
      fail("Should fail for null schema in REALTIME table");
    } catch (IllegalArgumentException e) {
      // expected
    }

    // null timeColumnName only
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for null timeColumnName in REALTIME table");
    } catch (IllegalStateException e) {
      // expected
    }

    // timeColumnName not present in schema
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for timeColumnName not present in schema for REALTIME table");
    } catch (IllegalStateException e) {
      // expected
    }

    // timeColumnName not present as valid time spec schema
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension(TIME_COLUMN, DataType.LONG)
        .build();
    tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid fieldSpec for timeColumnName in schema for REALTIME table");
    } catch (IllegalStateException e) {
      // expected
    }

    // valid
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setStreamConfigs(getStreamConfigs())
        .setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // OFFLINE table
    // null timeColumnName and schema - allowed in OFFLINE
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    try {
      TableConfigUtils.validate(tableConfig, null);
      fail("Should fail for null timeColumnName and null schema in OFFLINE table");
    } catch (IllegalArgumentException e) {
      // expected
    }

    // null schema only - allowed in OFFLINE
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      TableConfigUtils.validate(tableConfig, null);
      fail("Should fail for null schema in OFFLINE table");
    } catch (IllegalArgumentException e) {
      // expected
    }

    // null timeColumnName only - allowed in OFFLINE
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    TableConfigUtils.validate(tableConfig, schema);

    // non-null schema and timeColumnName, but timeColumnName not present in schema
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for timeColumnName not present in schema for OFFLINE table");
    } catch (IllegalStateException e) {
      // expected
    }

    // non-null schema and timeColumnName, but timeColumnName not present as a time spec in schema
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension(TIME_COLUMN, DataType.STRING)
        .build();
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for timeColumnName not present in schema for OFFLINE table");
    } catch (IllegalStateException e) {
      // expected
    }

    // valid
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    TableConfigUtils.validate(tableConfig, schema);
  }

  @Test
  public void validateDimensionTableConfig() {
    // dimension table with REALTIME type (should be OFFLINE)
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension(TIME_COLUMN, DataType.STRING)
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setIsDimTable(true)
        .setTimeColumnName(TIME_COLUMN)
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail with a Dimension table of type REALTIME");
    } catch (IllegalStateException e) {
      // expected
    }

    // dimension table without a schema
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIsDimTable(true)
        .setTimeColumnName(TIME_COLUMN)
        .build();
    try {
      TableConfigUtils.validate(tableConfig, null);
      fail("Should fail with a Dimension table without a schema");
    } catch (IllegalArgumentException e) {
      // expected
    }

    // dimension table without a Primary Key
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension(TIME_COLUMN, DataType.STRING)
        .build();
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIsDimTable(true)
        .setTimeColumnName(TIME_COLUMN)
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail with a Dimension without a primary key");
    } catch (IllegalStateException e) {
      // expected
    }

    // valid dimension table
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setIsDimTable(true).build();
    TableConfigUtils.validate(tableConfig, schema);
  }

  @Test
  public void ensureStorageQuotaConstraintsKeepsEnforcementModesOfDimensionTable() {
    // No storage quota: the default is filled in, the QPS quota and both enforcement modes are kept
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setIsDimTable(true)
        .setQuotaConfig(new QuotaConfig(null, "5", QuotaEnforcementMode.DISABLED, QuotaEnforcementMode.SHADOW))
        .build();
    TableConfigUtils.ensureStorageQuotaConstraints(tableConfig, "200M");
    QuotaConfig quotaConfig = tableConfig.getQuotaConfig();
    assertNotNull(quotaConfig);
    assertEquals(quotaConfig.getStorage(), "200M");
    assertEquals(quotaConfig.getMaxQPS(), 5.0);
    assertEquals(quotaConfig.getStorageQuotaEnforcementMode(), QuotaEnforcementMode.DISABLED);
    assertEquals(quotaConfig.getQueryQuotaEnforcementMode(), QuotaEnforcementMode.SHADOW);

    // Storage quota already set: the quota config is left untouched
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setIsDimTable(true)
        .setQuotaConfig(new QuotaConfig("100M", "5", QuotaEnforcementMode.SHADOW, QuotaEnforcementMode.SHADOW)).build();
    TableConfigUtils.ensureStorageQuotaConstraints(tableConfig, "200M");
    quotaConfig = tableConfig.getQuotaConfig();
    assertNotNull(quotaConfig);
    assertEquals(quotaConfig.getStorage(), "100M");
    assertEquals(quotaConfig.getStorageQuotaEnforcementMode(), QuotaEnforcementMode.SHADOW);
    assertEquals(quotaConfig.getQueryQuotaEnforcementMode(), QuotaEnforcementMode.SHADOW);
  }

  @Test
  public void validateDimensionTableSegmentAssignmentStrategy() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();

    // Valid: null segment assignment strategy
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIsDimTable(true)
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // Valid: allservers strategy using constant
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIsDimTable(true)
        .setSegmentAssignmentConfigMap(Map.of(InstancePartitionsType.OFFLINE.toString(),
            new SegmentAssignmentConfig(AssignmentStrategy.DIM_TABLE_SEGMENT_ASSIGNMENT_STRATEGY, null)))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // Invalid: other strategy
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIsDimTable(true)
        .setSegmentAssignmentConfigMap(Map.of(InstancePartitionsType.OFFLINE.toString(),
            new SegmentAssignmentConfig("replicaGroup", null)))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail with invalid segment assignment strategy for dimension table");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("can only use '"
          + AssignmentStrategy.DIM_TABLE_SEGMENT_ASSIGNMENT_STRATEGY + "' segment assignment strategy"));
    }
  }

  @Test
  public void validateIngestionConfig() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    // null ingestion config
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setIngestionConfig(null).build();
    TableConfigUtils.validate(tableConfig, schema);

    // null filter config, transform config
    IngestionConfig ingestionConfig = new IngestionConfig();
    tableConfig.setIngestionConfig(ingestionConfig);
    TableConfigUtils.validate(tableConfig, schema);

    // null filter function
    ingestionConfig.setFilterConfig(new FilterConfig(null));
    TableConfigUtils.validate(tableConfig, schema);

    // valid filterFunction
    ingestionConfig.setFilterConfig(new FilterConfig("startsWith(columnX, \"myPrefix\")"));
    TableConfigUtils.validate(tableConfig, schema);

    // valid filterFunction
    ingestionConfig.setFilterConfig(new FilterConfig("Groovy({x == 10}, x)"));
    TableConfigUtils.validate(tableConfig, schema);

    // invalid filter function
    ingestionConfig.setFilterConfig(new FilterConfig("Groovy(badExpr)"));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail on invalid filter function string");
    } catch (IllegalStateException e) {
      // expected
    }

    ingestionConfig.setFilterConfig(new FilterConfig("fakeFunction(xx)"));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid filter function");
    } catch (IllegalStateException e) {
      // expected
    }

    // empty transform configs
    ingestionConfig.setFilterConfig(null);
    ingestionConfig.setTransformConfigs(List.of());
    TableConfigUtils.validate(tableConfig, schema);

    // transformed column not in schema
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "reverse(anotherCol)")));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for transformedColumn not present in schema");
    } catch (IllegalStateException e) {
      // expected
    }

    // using a transformation column in an aggregation
    IndexingConfig indexingConfig = new IndexingConfig();
    indexingConfig.setNoDictionaryColumns(List.of("twiceSum"));
    tableConfig.setIndexingConfig(indexingConfig);
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addMetric("twiceSum", DataType.DOUBLE).build();
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("twice", "col * 2")));
    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("twiceSum", "SUM(twice)")));
    TableConfigUtils.validate(tableConfig, schema);

    // valid transform configs
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    indexingConfig.setNoDictionaryColumns(List.of("myCol"));
    ingestionConfig.setAggregationConfigs(null);
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "reverse(anotherCol)")));
    TableConfigUtils.validate(tableConfig, schema);

    Schema transformSchema = schema;
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "now()")));
    TableConfigUtils.validate(tableConfig, transformSchema);

    TableConfig realtimeTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setStreamConfigs(getStreamConfigs())
        .setIngestionConfig(ingestionConfig)
        .build();
    IllegalStateException nonDeterministicError = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(realtimeTableConfig, transformSchema));
    assertTrue(nonDeterministicError.getMessage().contains("Function 'now' has VOLATILE volatility"));
    TableConfigUtils.validate(realtimeTableConfig, transformSchema, null, realtimeTableConfig);

    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "plus(now(), 1)")));
    nonDeterministicError = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(realtimeTableConfig, transformSchema));
    assertTrue(nonDeterministicError.getMessage().contains("Function 'now' has VOLATILE volatility"));

    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "rand()")));
    nonDeterministicError = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(realtimeTableConfig, transformSchema));
    assertTrue(nonDeterministicError.getMessage().contains("Function 'rand' has VOLATILE volatility"));

    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "reqId('unused')")));
    nonDeterministicError = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(realtimeTableConfig, transformSchema));
    assertTrue(nonDeterministicError.getMessage().contains("Function 'reqid' has STABLE volatility"),
        nonDeterministicError.getMessage());

    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "rand(123)")));
    TableConfigUtils.validate(realtimeTableConfig, transformSchema);

    // Legacy schema-level transforms are also part of the ingestion pipeline. A new table must reject them, while
    // validation of an existing table stays permissive so unrelated config updates are not stranded.
    ingestionConfig.setTransformConfigs(List.of());
    schema.getFieldSpecFor("myCol").setTransformFunction("now()");
    nonDeterministicError =
        expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableConfig, transformSchema));
    assertTrue(nonDeterministicError.getMessage().contains("Function 'now' has VOLATILE volatility"));
    TableConfigUtils.validate(tableConfig, schema, null, tableConfig);
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "rand(123)")));
    TableConfigUtils.validate(tableConfig, schema);

    IngestionConfig noOverrideIngestionConfig = new IngestionConfig();
    noOverrideIngestionConfig.setTransformConfigs(List.of());
    TableConfig noOverrideTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIngestionConfig(noOverrideIngestionConfig)
        .build();
    nonDeterministicError = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(noOverrideTableConfig, transformSchema, null, tableConfig));
    assertTrue(nonDeterministicError.getMessage().contains("Function 'now' has VOLATILE volatility"));

    schema.getFieldSpecFor("myCol").setTransformFunction(null);

    // valid transform configs
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addMetric("transformedCol", DataType.LONG)
        .build();
    ingestionConfig.setTransformConfigs(Arrays.asList(new TransformConfig("myCol", "reverse(anotherCol)"),
        new TransformConfig("transformedCol", "Groovy({x+y}, x, y)")));
    TableConfigUtils.validate(tableConfig, schema);

    // invalid transform config since Groovy is disabled
    try {
      TableConfigUtils.setDisableGroovy(true);
      TableConfigUtils.validate(tableConfig, schema);
      // Reset to false
      TableConfigUtils.setDisableGroovy(false);
      fail("Should fail when Groovy functions disabled but found in transform config");
    } catch (IllegalStateException e) {
      // expected
    }

    // Using peer download scheme with replication of 1
    ingestionConfig.setTransformConfigs(null);
    SegmentsValidationAndRetentionConfig segmentsValidationAndRetentionConfig =
        new SegmentsValidationAndRetentionConfig();
    segmentsValidationAndRetentionConfig.setReplication("1");
    segmentsValidationAndRetentionConfig.setPeerSegmentDownloadScheme(CommonConstants.HTTP_PROTOCOL);
    tableConfig.setValidationConfig(segmentsValidationAndRetentionConfig);
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail when peer download scheme is used with replication of 1");
    } catch (IllegalStateException e) {
      // expected
      assertEquals(e.getMessage(), "peerSegmentDownloadScheme can't be used when replication is < 2");
    }

    segmentsValidationAndRetentionConfig.setReplication("2");
    tableConfig.setValidationConfig(segmentsValidationAndRetentionConfig);
    try {
      TableConfigUtils.validate(tableConfig, schema);
    } catch (IllegalStateException e) {
      // expected
      fail("Should not fail when peer download scheme is used with replication of > 1");
    }

    // invalid filter config since Groovy is disabled
    ingestionConfig.setFilterConfig(new FilterConfig("Groovy({timestamp > 0}, timestamp)"));
    try {
      TableConfigUtils.setDisableGroovy(true);
      TableConfigUtils.validate(tableConfig, schema);
      // Reset to false
      TableConfigUtils.setDisableGroovy(false);
      fail("Should fail when Groovy functions disabled but found in filter config");
    } catch (IllegalStateException e) {
      // expected
    }

    // null transform column name
    ingestionConfig.setFilterConfig(null);
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig(null, "reverse(anotherCol)")));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for null column name in transform config");
    } catch (IllegalStateException e) {
      // expected
    }

    // null transform function string
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", null)));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for null transform function in transform config");
    } catch (IllegalStateException e) {
      // expected
    }

    // invalid function
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "fakeFunction(col)")));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid transform function in transform config");
    } catch (IllegalStateException e) {
      // expected
    }

    // invalid function
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "Groovy(badExpr)")));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid transform function in transform config");
    } catch (IllegalStateException e) {
      // expected
    }

    // input field name used as destination field
    ingestionConfig.setTransformConfigs(List.of(new TransformConfig("myCol", "reverse(myCol)")));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail due to use of myCol as arguments and columnName");
    } catch (IllegalStateException e) {
      // expected
    }

    // input field name used as destination field
    ingestionConfig.setTransformConfigs(
        List.of(new TransformConfig("myCol", "Groovy({x + y + myCol}, x, myCol, y)")));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail due to use of myCol as arguments and columnName");
    } catch (IllegalStateException e) {
      // expected
    }

    // duplicate transform config
    ingestionConfig.setTransformConfigs(
        Arrays.asList(new TransformConfig("myCol", "reverse(x)"), new TransformConfig("myCol", "lower(y)")));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail due to duplicate transform config");
    } catch (IllegalStateException e) {
      // expected
    }

    // derived columns - should pass
    ingestionConfig.setTransformConfigs(Arrays.asList(new TransformConfig("transformedCol", "reverse(x)"),
        new TransformConfig("myCol", "lower(transformedCol)")));
    TableConfigUtils.validate(tableConfig, schema);

    // intermediate column NOT in the schema but consumed as the input of another transform - should pass.
    // Enables chained / parse-once transforms (e.g. obj = jsonExtractObject(col); field = JSONPATHSTRING(obj, ...)).
    ingestionConfig.setTransformConfigs(Arrays.asList(new TransformConfig("intermediateCol", "reverse(anotherCol)"),
        new TransformConfig("myCol", "lower(intermediateCol)")));
    TableConfigUtils.validate(tableConfig, schema);

    // same as above but the consumer is listed BEFORE the producer - the check is order-independent, should pass
    ingestionConfig.setTransformConfigs(Arrays.asList(new TransformConfig("myCol", "lower(intermediateCol)"),
        new TransformConfig("intermediateCol", "reverse(anotherCol)")));
    TableConfigUtils.validate(tableConfig, schema);

    // destination column NOT in the schema and NOT consumed by any other transform - should fail (typo protection)
    ingestionConfig.setTransformConfigs(
        List.of(new TransformConfig("notInSchemaCol", "reverse(anotherCol)")));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail: destination column not in schema and not consumed by another transform");
    } catch (IllegalStateException e) {
      // expected
    }

    // multi-hop chain whose LEAF is a non-schema column consumed by nothing - still fails. Typo protection holds
    // across a chain: 'intermediateCol' is allowed (consumed by 'danglingLeaf'), but 'danglingLeaf' itself is not in
    // the schema and is referenced by nothing, so validation fails on it.
    ingestionConfig.setTransformConfigs(Arrays.asList(new TransformConfig("intermediateCol", "reverse(anotherCol)"),
        new TransformConfig("danglingLeaf", "lower(intermediateCol)")));
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail: chain leaf 'danglingLeaf' is not in the schema and is consumed by nothing");
    } catch (IllegalStateException e) {
      // expected
    }

    // a 2-node cycle among non-schema columns passes this validation (each is referenced by the other), consistent
    // with cycles among schema columns - TableConfigUtils does not do cycle detection; a cycle is caught later by
    // ExpressionTransformer's topological sort at ingestion time.
    ingestionConfig.setTransformConfigs(Arrays.asList(new TransformConfig("cycleA", "reverse(cycleB)"),
        new TransformConfig("cycleB", "lower(cycleA)")));
    TableConfigUtils.validate(tableConfig, schema);
    ingestionConfig.setTransformConfigs(null);

    // invalid field name in schema with matching prefix from complexConfigType's prefixesToRename
    ingestionConfig.setTransformConfigs(null);
    ingestionConfig.setComplexTypeConfig(
        new ComplexTypeConfig(null, ".", null, Map.of("after.", "")));
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addMultiValueDimension("after.test", DataType.STRING)
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail due to name conflict from field name in schema with a prefix in prefixesToRename");
    } catch (IllegalStateException e) {
      // expected
    }
  }

  @Test
  public void ingestionSourceFieldConfigsTest() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    IngestionConfig ingestionConfig = new IngestionConfig();
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setIngestionConfig(ingestionConfig).build();

    // A field configured once per phase, plus a field shared across phases, are all valid.
    ingestionConfig.setSourceFieldConfigs(List.of(
        new SourceFieldConfig("preOnly", PinotDataType.LONG, true),
        new SourceFieldConfig("postOnly", PinotDataType.STRING, false),
        new SourceFieldConfig("shared", PinotDataType.LONG, true),
        new SourceFieldConfig("shared", PinotDataType.INT, false)
    ));
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    // The same field twice within the same phase is rejected.
    ingestionConfig.setSourceFieldConfigs(List.of(
        new SourceFieldConfig("dup", PinotDataType.LONG, false),
        new SourceFieldConfig("dup", PinotDataType.INT, false)
    ));
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail on duplicate SourceFieldConfig within the same phase");
    } catch (IllegalStateException e) {
      // expected
    }
  }

  @Test
  public void ingestionAggregationConfigsTest() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime("timeColumn", DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("d1", "SUM(s1)")));
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .build();
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to destination column not being in schema");
    } catch (IllegalStateException e) {
      // expected
    }

    schema.addField(new DimensionFieldSpec("d1", DataType.DOUBLE, true));
    tableConfig.getIndexingConfig().setAggregateMetrics(true);
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to aggregateMetrics being set");
    } catch (IllegalStateException e) {
      // expected
    }

    tableConfig.getIndexingConfig().setAggregateMetrics(false);
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to aggregation column being a dimension");
    } catch (IllegalStateException e) {
      // expected
    }

    schema.addField(new MetricFieldSpec("m1", DataType.DOUBLE));
    // Mark the metric as no-dictionary up front (a requirement validated by validateMetricsAggregation, covered in
    // metricsAggregationValidationTest) so the steps below exercise the per-aggregation-config function validation.
    IndexingConfig indexingConfig = new IndexingConfig();
    indexingConfig.setNoDictionaryColumns(List.of("m1"));
    tableConfig.setIndexingConfig(indexingConfig);

    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig(null, null)));
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to null columnName/aggregationFunction");
    } catch (IllegalStateException e) {
      // expected
    }

    ingestionConfig.setAggregationConfigs(
        Arrays.asList(new AggregationConfig("m1", "SUM(s1)"), new AggregationConfig("m1", "SUM(s2)")));
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to duplicate destination column");
    } catch (IllegalStateException e) {
      // expected
    }

    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("m1", "SUM s1")));
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to invalid aggregation function");
    } catch (IllegalStateException e) {
      // expected
    }

    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("m1", "SUM(s1 - s2)")));
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to inner value not being a column");
    } catch (IllegalStateException e) {
      // expected
    }

    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("m1", "SUM(m1)")));
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("m1", "SUM(s1)")));
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    schema.addField(new MetricFieldSpec("m2", DataType.DOUBLE));
    indexingConfig.setNoDictionaryColumns(List.of("m1", "m2"));
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to one metric column not being aggregated");
    } catch (IllegalStateException e) {
      // expected
    }

    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addMetric("d1", DataType.BYTES).build();
    // distinctcounthllmv is not supported, we expect this to not validate
    List<AggregationConfig> aggregationConfigs = Arrays.asList(new AggregationConfig("d1", "DISTINCTCOUNTHLLMV(s1)"));
    ingestionConfig.setAggregationConfigs(aggregationConfigs);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("myTable_REALTIME")
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("d1"))
        .build();

    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to not supported aggregation function");
    } catch (IllegalStateException e) {
      // expected
    }

    // distinctcounthll, expect that the function name in various forms (with and without underscores) still validates
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addMetric("d1", DataType.BYTES)
        .addMetric("d2", DataType.BYTES)
        .addMetric("d3", DataType.BYTES)
        .addMetric("d4", DataType.BYTES)
        .addMetric("d5", DataType.BYTES)
        .build();

    aggregationConfigs = Arrays.asList(new AggregationConfig("d1", "distinct_count_hll(s1)"),
        new AggregationConfig("d2", "DISTINCTCOUNTHLL(s1)"), new AggregationConfig("d3", "distinctcounthll(s1)"),
        new AggregationConfig("d4", "DISTINCTCOUNT_HLL(s1)"), new AggregationConfig("d5", "DISTINCT_COUNT_HLL(s1)"));

    ingestionConfig.setAggregationConfigs(aggregationConfigs);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("myTable_REALTIME")
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("d1", "d2", "d3", "d4", "d5"))
        .build();

    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      fail("Should not fail due to valid aggregation function", e);
    }

    // distinctcounthllplus, expect that the function name in various forms still validates
    aggregationConfigs = Arrays.asList(new AggregationConfig("d1", "distinct_count_hll_plus(s1)"),
        new AggregationConfig("d2", "DISTINCTCOUNTHLLPLUS(s1)"),
        new AggregationConfig("d3", "distinctcounthllplus(s1)"),
        new AggregationConfig("d4", "DISTINCTCOUNT_HLL_PLUS(s1)"),
        new AggregationConfig("d5", "DISTINCT_COUNT_HLL_PLUS(s1)"));

    ingestionConfig.setAggregationConfigs(aggregationConfigs);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("myTable_REALTIME")
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("d1", "d2", "d3", "d4", "d5"))
        .build();

    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      fail("Should not fail due to valid aggregation function", e);
    }

    // distinctcounthllplus, expect sp above 25 to not validate
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addMetric("d1", DataType.BYTES).build();

    aggregationConfigs = List.of(new AggregationConfig("d1", "DISTINCTCOUNTHLLPLUS(s1, 12, 26)"));
    ingestionConfig.setAggregationConfigs(aggregationConfigs);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("myTable_REALTIME")
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("d1"))
        .build();

    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to sp above 25");
    } catch (IllegalStateException e) {
      // expected
    }

    // distinctcounthllplus, expect sp above 0 to not validate because the aggregated value is not of fixed size
    aggregationConfigs = List.of(new AggregationConfig("d1", "DISTINCTCOUNTHLLPLUS(s1, 12, 20)"));
    ingestionConfig.setAggregationConfigs(aggregationConfigs);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("myTable_REALTIME")
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("d1"))
        .build();

    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to sp above 0");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("must have fixed size aggregated value"), e.getMessage());
    }

    // distinctcounthll, expect not specified log2m argument to default to 8
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addMetric("d1", DataType.BYTES).build();

    aggregationConfigs = Arrays.asList(new AggregationConfig("d1", "DISTINCTCOUNTHLL(s1)"));
    ingestionConfig.setAggregationConfigs(aggregationConfigs);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("myTable_REALTIME")
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("d1"))
        .build();

    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      fail("Log2m should have defaulted to 8", e);
    }

    aggregationConfigs = Arrays.asList(new AggregationConfig("d1", "s1 + s2"));
    ingestionConfig.setAggregationConfigs(aggregationConfigs);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("myTable_REALTIME")
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("d1"))
        .build();

    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail due to multiple arguments");
    } catch (IllegalArgumentException e) {
      // expected
    }

    // sumprecision, expect that the function name in various forms (with and without underscores) still validates
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("s1", DataType.BIG_DECIMAL)
        .addMetric("d1", DataType.BIG_DECIMAL)
        .addMetric("d2", DataType.BIG_DECIMAL)
        .addMetric("d3", DataType.BIG_DECIMAL)
        .addMetric("d4", DataType.BIG_DECIMAL)
        .build();

    aggregationConfigs = Arrays.asList(new AggregationConfig("d1", "sum_precision(s1, 10, 32)"),
        new AggregationConfig("d2", "SUM_PRECISION(s1, 1)"), new AggregationConfig("d3", "sumprecision(s1, 2)"),
        new AggregationConfig("d4", "SUMPRECISION(s1, 10, 99)"));

    ingestionConfig.setAggregationConfigs(aggregationConfigs);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("myTable_REALTIME")
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("d1", "d2", "d3", "d4", "d5"))
        .build();
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    // with too many arguments should fail
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("s1", DataType.BIG_DECIMAL)
        .addMetric("d1", DataType.BIG_DECIMAL)
        .build();

    aggregationConfigs = Arrays.asList(new AggregationConfig("d1", "sum_precision(s1, 10, 32, 99)"));

    ingestionConfig.setAggregationConfigs(aggregationConfigs);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("myTable_REALTIME")
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("d1"))
        .build();

    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should have failed with too many arguments but didn't");
    } catch (IllegalStateException e) {
      // Expected
    }
  }

  @Test
  public void metricsAggregationValidationTest() {
    // A COMPLEX column is neither a valid aggregation key nor an aggregatable metric, so metrics aggregation (via
    // either the aggregateMetrics flag or ingestion aggregationConfigs) cannot be enabled when the schema contains one.
    Schema schemaWithComplex = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime("timeColumn", DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .addMetric("m1", DataType.LONG)
        .addComplex("complexCol", DataType.MAP, Map.of())
        .build();

    TableConfig aggregateMetricsConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setAggregateMetrics(true)
        .setNoDictionaryColumns(List.of("m1"))
        .build();
    assertMetricsAggregationValidationFails(aggregateMetricsConfig, schemaWithComplex, "COMPLEX columns");

    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("m1", "SUM(s1)")));
    TableConfig aggregationConfigsConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .setNoDictionaryColumns(List.of("m1"))
        .build();
    assertMetricsAggregationValidationFails(aggregationConfigsConfig, schemaWithComplex, "COMPLEX columns");

    // A multi-value dimension cannot be used as an aggregation key.
    Schema schemaWithMvDimension = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime("timeColumn", DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .addMultiValueDimension("mvDim", DataType.INT)
        .addMetric("m1", DataType.LONG)
        .build();
    assertMetricsAggregationValidationFails(aggregationConfigsConfig, schemaWithMvDimension,
        "multi-value dimension column");

    // Metric columns must be no-dictionary, for both mechanisms.
    Schema schemaWithSvColumns = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime("timeColumn", DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .addSingleValueDimension("d1", DataType.INT)
        .addMetric("m1", DataType.LONG)
        .build();
    TableConfig dictMetricAggregateMetricsConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setAggregateMetrics(true)
        .build();
    assertMetricsAggregationValidationFails(dictMetricAggregateMetricsConfig, schemaWithSvColumns,
        "must be a no-dictionary column when metrics aggregation is enabled");

    IngestionConfig dictMetricIngestionConfig = new IngestionConfig();
    dictMetricIngestionConfig.setAggregationConfigs(List.of(new AggregationConfig("m1", "SUM(s1)")));
    TableConfig dictMetricAggregationConfigsConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(dictMetricIngestionConfig)
        .build();
    assertMetricsAggregationValidationFails(dictMetricAggregationConfigsConfig, schemaWithSvColumns,
        "must be a no-dictionary column when metrics aggregation is enabled");

    // Metrics aggregation is incompatible with dedup, for both mechanisms.
    TableConfig dedupAggregateMetricsConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setAggregateMetrics(true)
        .setNoDictionaryColumns(List.of("m1"))
        .setDedupConfig(new DedupConfig())
        .build();
    assertMetricsAggregationValidationFails(dedupAggregateMetricsConfig, schemaWithSvColumns,
        "Metrics aggregation and dedup cannot be enabled together");

    IngestionConfig dedupIngestionConfig = new IngestionConfig();
    dedupIngestionConfig.setAggregationConfigs(List.of(new AggregationConfig("m1", "SUM(s1)")));
    TableConfig dedupAggregationConfigsConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(dedupIngestionConfig)
        .setNoDictionaryColumns(List.of("m1"))
        .setDedupConfig(new DedupConfig())
        .build();
    assertMetricsAggregationValidationFails(dedupAggregationConfigsConfig, schemaWithSvColumns,
        "Metrics aggregation and dedup cannot be enabled together");

    // Valid: single-value dimensions, a no-dictionary metric, and no COMPLEX column.
    TableConfig validConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setAggregateMetrics(true)
        .setNoDictionaryColumns(List.of("m1"))
        .build();
    TableConfigUtils.validateIngestionConfig(validConfig, schemaWithSvColumns);
  }

  private void assertMetricsAggregationValidationFails(TableConfig tableConfig, Schema schema,
      String expectedMessageSubstring) {
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail with message containing: " + expectedMessageSubstring);
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains(expectedMessageSubstring),
          "Expected message containing '" + expectedMessageSubstring + "' but got: " + e.getMessage());
    }
  }

  @Test
  public void ingestionStreamConfigsTest() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime("timeColumn", DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    Map<String, String> streamConfigs = getStreamConfigs();
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setStreamIngestionConfig(new StreamIngestionConfig(Arrays.asList(streamConfigs, streamConfigs)));
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfig)
        .build();

    // Multiple stream configs are allowed
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      fail("Multiple stream configs should be supported");
    }

    // stream config should be valid
    ingestionConfig.setStreamIngestionConfig(new StreamIngestionConfig(List.of(streamConfigs)));
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    // validate the proto decoder
    streamConfigs = getKafkaStreamConfigs();
    //test config should be valid
    TableConfigUtils.validateStreamConfig(new StreamConfig("test", streamConfigs));
    streamConfigs.remove("stream.kafka.decoder.prop.descriptorFile");
    try {
      TableConfigUtils.validateStreamConfig(new StreamConfig("test", streamConfigs));
      fail("Should fail without descriptor file");
    } catch (IllegalStateException e) {
      // expected
    }
    streamConfigs = getKafkaStreamConfigs();
    streamConfigs.remove("stream.kafka.decoder.prop.protoClassName");
    try {
      TableConfigUtils.validateStreamConfig(new StreamConfig("test", streamConfigs));
      fail("Should fail without descriptor proto class name");
    } catch (IllegalStateException e) {
      // expected
    }
    //validate the protobuf pulsar config
    streamConfigs = getPulsarStreamConfigs();
    //test config should be valid
    TableConfigUtils.validateStreamConfig(new StreamConfig("test", streamConfigs));
    //remove the descriptor file, should fail
    streamConfigs.remove("stream.pulsar.decoder.prop.descriptorFile");
    try {
      TableConfigUtils.validateStreamConfig(new StreamConfig("test", streamConfigs));
      fail("Should fail without descriptor file");
    } catch (IllegalStateException e) {
      // expected
    }
    streamConfigs = getPulsarStreamConfigs();
    //remove the proto class name, should fail
    streamConfigs.remove("stream.pulsar.decoder.prop.protoClassName");
    try {
      TableConfigUtils.validateStreamConfig(new StreamConfig("test", streamConfigs));
      fail("Should fail without descriptor proto class name");
    } catch (IllegalStateException e) {
      // expected
    }

    // When size based threshold is specified, default rows should not be set
    streamConfigs = getKafkaStreamConfigs();
    streamConfigs.remove(StreamConfigProperties.SEGMENT_FLUSH_THRESHOLD_SEGMENT_SIZE);
    streamConfigs.remove(StreamConfigProperties.DEPRECATED_SEGMENT_FLUSH_DESIRED_SIZE);
    streamConfigs.put(StreamConfigProperties.SEGMENT_FLUSH_THRESHOLD_SEGMENT_SIZE, "100m");
    streamConfigs.remove(StreamConfigProperties.SEGMENT_FLUSH_THRESHOLD_ROWS);
    TableConfigUtils.validateStreamConfig(new StreamConfig("test", streamConfigs));

    streamConfigs.put(StreamConfigProperties.SEGMENT_FLUSH_THRESHOLD_ROWS, "1000");
    try {
      TableConfigUtils.validateStreamConfig(new StreamConfig("test", streamConfigs));
      fail("Should fail when both rows and size based threshold are specified");
    } catch (IllegalStateException e) {
      // expected
    }

    // Legacy behavior: allow size based threshold to be explicitly set to 0
    streamConfigs.put(StreamConfigProperties.SEGMENT_FLUSH_THRESHOLD_ROWS, "0");
    TableConfigUtils.validateStreamConfig(new StreamConfig("test", streamConfigs));

    // Test for multiple stream configs with pauseless consumption enabled - should fail
    StreamIngestionConfig streamIngestionConfigWithPauseless =
        new StreamIngestionConfig(Arrays.asList(streamConfigs, streamConfigs));
    streamIngestionConfigWithPauseless.setPauselessConsumptionEnabled(true);

    IngestionConfig ingestionConfigWithPauseless = new IngestionConfig();
    ingestionConfigWithPauseless.setStreamIngestionConfig(streamIngestionConfigWithPauseless);

    TableConfig tableConfigWithPauseless = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfigWithPauseless)
        .build();

    try {
      TableConfigUtils.validate(tableConfigWithPauseless, schema);
      fail("Should fail when pauseless consumption is enabled with multiple stream configs");
    } catch (IllegalStateException e) {
      // Expected - should fail with specific error message
      assertTrue(
          e.getMessage().contains("Multiple stream configs are not supported with pauseless consumption enabled"));
    }

    // Test for multiple stream configs with pauseless consumption disabled - should pass
    StreamIngestionConfig streamIngestionConfigWithoutPauseless =
        new StreamIngestionConfig(Arrays.asList(streamConfigs, streamConfigs));
    streamIngestionConfigWithoutPauseless.setPauselessConsumptionEnabled(false);

    IngestionConfig ingestionConfigWithoutPauseless = new IngestionConfig();
    ingestionConfigWithoutPauseless.setStreamIngestionConfig(streamIngestionConfigWithoutPauseless);

    TableConfig tableConfigWithoutPauseless = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfigWithoutPauseless)
        .build();

    try {
      TableConfigUtils.validate(tableConfigWithoutPauseless, schema);
      fail("Should fail when duplicate topic names are present in multiple stream configs");
    } catch (IllegalStateException e) {
      // Expected - should fail with specific error message
      assertTrue(
          e.getMessage().contains("Duplicate topic names found in streamConfigs:"));
    }

    // Test for multiple stream configs with pauseless consumption disabled and unique topic names - should pass
    Map<String, String> anotherStreamConfig = new HashMap<>(streamConfigs);
    anotherStreamConfig.put("stream.kafka.topic.name", "myTopic2");
    StreamIngestionConfig streamIngestionConfigWithoutPauselessUniqueTopics =
        new StreamIngestionConfig(Arrays.asList(streamConfigs, anotherStreamConfig));
    streamIngestionConfigWithoutPauselessUniqueTopics.setPauselessConsumptionEnabled(false);

    IngestionConfig ingestionConfigWithoutPauselessUniqueTopics = new IngestionConfig();
    ingestionConfigWithoutPauselessUniqueTopics.setStreamIngestionConfig(
        streamIngestionConfigWithoutPauselessUniqueTopics);
    TableConfig tableConfigWithoutPauselessUniqueTopics = new TableConfigBuilder(TableType.REALTIME)
        .setTableName(TABLE_NAME)
        .setTimeColumnName("timeColumn")
        .setIngestionConfig(ingestionConfigWithoutPauselessUniqueTopics)
        .build();
    try {
      TableConfigUtils.validate(tableConfigWithoutPauselessUniqueTopics, schema);
    } catch (IllegalStateException e) {
      fail("Should not fail when pauseless consumption is disabled with multiple stream configs with unique topics");
    }
  }

  @Test
  public void ingestionServerIngestionOomProtectionTest() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    StreamIngestionConfig streamIngestionConfig =
        new StreamIngestionConfig(List.of(getStreamConfigs()));
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setIngestionConfig(ingestionConfig)
        .build();
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    streamIngestionConfig.setOomProtection(Enablement.ENABLE);
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    streamIngestionConfig.setOomProtection(Enablement.DISABLE);
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    streamIngestionConfig.setOomProtection(Enablement.DEFAULT);
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    streamIngestionConfig.setOomProtection(null);
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);
  }

  @Test
  public void ingestionBatchConfigsTest() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();

    Map<String, String> batchConfigMap = new HashMap<>();
    batchConfigMap.put(BatchConfigProperties.INPUT_DIR_URI, "s3://foo");
    batchConfigMap.put(BatchConfigProperties.OUTPUT_DIR_URI, "gs://bar");
    batchConfigMap.put(BatchConfigProperties.INPUT_FS_CLASS, "org.foo.S3FS");
    batchConfigMap.put(BatchConfigProperties.OUTPUT_FS_CLASS, "org.foo.GcsFS");
    batchConfigMap.put(BatchConfigProperties.INPUT_FORMAT, "avro");
    batchConfigMap.put(BatchConfigProperties.RECORD_READER_CLASS, "org.foo.Reader");

    IngestionConfig ingestionConfig = new IngestionConfig();
    // TODO: Check if we should allow duplicate config maps
    ingestionConfig.setBatchIngestionConfig(
        new BatchIngestionConfig(Arrays.asList(batchConfigMap, batchConfigMap), null, null));
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setIngestionConfig(ingestionConfig).build();
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);
  }

  @Test
  public void ingestionConfigForDimensionTableTest() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).setPrimaryKeyColumns(List.of("pk")).build();

    Map<String, String> batchConfigMap = new HashMap<>();
    batchConfigMap.put(BatchConfigProperties.INPUT_DIR_URI, "s3://foo");
    batchConfigMap.put(BatchConfigProperties.OUTPUT_DIR_URI, "gs://bar");
    batchConfigMap.put(BatchConfigProperties.INPUT_FS_CLASS, "org.foo.S3FS");
    batchConfigMap.put(BatchConfigProperties.OUTPUT_FS_CLASS, "org.foo.GcsFS");
    batchConfigMap.put(BatchConfigProperties.INPUT_FORMAT, "avro");
    batchConfigMap.put(BatchConfigProperties.RECORD_READER_CLASS, "org.foo.Reader");

    // valid dimension table ingestion config
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setBatchIngestionConfig(
        new BatchIngestionConfig(List.of(batchConfigMap), "REFRESH", null));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIsDimTable(true)
        .setIngestionConfig(ingestionConfig)
        .build();
    TableConfigUtils.validateIngestionConfig(tableConfig, schema);

    // dimension tables should have batch ingestion config
    ingestionConfig.setBatchIngestionConfig(null);
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail for Dimension table without batch ingestion config");
    } catch (IllegalStateException e) {
      // expected
    }

    // dimension tables should have batch ingestion config of type REFRESH
    ingestionConfig.setBatchIngestionConfig(
        new BatchIngestionConfig(List.of(batchConfigMap), "APPEND", null));
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, schema);
      fail("Should fail for Dimension table with ingestion type APPEND (should be REFRESH)");
    } catch (IllegalStateException e) {
      // expected
    }
  }

  @Test
  public void validateTierConfigs() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    // null tier configs
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(null).build();
    TableConfigUtils.validate(tableConfig, schema);

    // empty tier configs
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTierConfigList(List.of())
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // 1 tier configs
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null)))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // 2 tier configs, case insensitive check
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE.toLowerCase(), "30d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null),
            new TierConfig("tier2", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "40d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE.toLowerCase(), "tier2_tag_OFFLINE", null, null)))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    //realtime table
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setStreamConfigs(getStreamConfigs())
        .setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE.toLowerCase(), "tier1_tag_OFFLINE", null, null),
            new TierConfig("tier2", TierFactory.TIME_SEGMENT_SELECTOR_TYPE.toLowerCase(), "40d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier2_tag_OFFLINE", null, null)))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // tier name empty
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTierConfigList(List.of(new TierConfig("", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null,
            TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null)))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should have failed due to empty tier name");
    } catch (IllegalStateException e) {
      // expected
    }

    // tier name repeats
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("sameTierName", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null),
            new TierConfig("sameTierName", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "100d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier2_tag_OFFLINE", null, null)))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should have failed due to duplicate tier name");
    } catch (IllegalStateException e) {
      // expected
    }

    // segmentSelectorType invalid
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null),
            new TierConfig("tier2", "unsupportedSegmentSelector", "40d", null, TierFactory.PINOT_SERVER_STORAGE_TYPE,
                "tier2_tag_OFFLINE", null, null)))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should have failed due to invalid segmentSelectorType");
    } catch (IllegalStateException e) {
      // expected
    }

    // segmentAge not provided for TIME segmentSelectorType
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, null, null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null),
            new TierConfig("tier2", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "40d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier2_tag_OFFLINE", null, null)))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should have failed due to missing segmentAge");
    } catch (IllegalStateException e) {
      // expected
    }

    // segmentAge invalid
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null),
            new TierConfig("tier2", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "3600", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier2_tag_OFFLINE", null, null)))
        .build();

    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should have failed due to invalid segment age");
    } catch (IllegalStateException e) {
      // expected
    }

    // `consuming` is reserved for the synthetic lifecycle tier, and still validates as a configured storage tier name
    // for backward compatibility.
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setStreamConfigs(getStreamConfigs())
        .setTierConfigList(List.of(
            new TierConfig("consuming", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "consuming_tag_REALTIME", null, null)))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // fixedSegmentSelector
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.FIXED_SEGMENT_SELECTOR_TYPE, null, null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null)))
        .build();
    TableConfigUtils.validate(tableConfig, schema);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTierConfigList(List.of(new TierConfig("tier1", TierFactory.FIXED_SEGMENT_SELECTOR_TYPE, "30d", List.of(),
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null)))
        .build();
    TableConfigUtils.validate(tableConfig, schema);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTierConfigList(
            List.of(new TierConfig("tier1", TierFactory.FIXED_SEGMENT_SELECTOR_TYPE, null, List.of("seg0", "seg1"),
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null)))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // storageType invalid
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null, "unsupportedStorageType",
                "tier1_tag_OFFLINE", null, null),
            new TierConfig("tier2", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "40d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier2_tag_OFFLINE", null, null)))
        .build();

    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should have failed due to invalid storage type");
    } catch (IllegalStateException e) {
      // expected
    }

    // serverTag not provided for PINOT_SERVER storageType
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag_OFFLINE", null, null),
            new TierConfig("tier2", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "40d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, null, null, null)))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should have failed due to ");
    } catch (IllegalStateException e) {
      // expected
    }

    // serverTag invalid
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier1_tag", null, null),
            new TierConfig("tier2", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "40d", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier2_tag_OFFLINE", null, null)))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should have failed due to invalid server tag");
    } catch (IllegalStateException e) {
      // expected
    }
  }

  @Test
  public void testTableName() {
    String[] malformedTableName = {"test.test.table", "test table"};
    for (int i = 0; i < 2; i++) {
      String tableName = malformedTableName[i];
      TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(tableName).build();
      try {
        TableConfigUtils.validateTableName(tableConfig);
        fail("Should fail for malformed table name : " + tableName);
      } catch (IllegalStateException e) {
        // expected
      }
    }

    String[] allowedTableName = {"test.table", "testTable"};
    for (int i = 0; i < 2; i++) {
      String tableName = allowedTableName[i];
      TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(tableName).build();
      TableConfigUtils.validateTableName(tableConfig);
    }
  }

  @Test
  // Legacy fixtures verify automatic migration without changing effective index settings.
  @SuppressWarnings("removal")
  public void testMigrateLegacyFieldConfigs()
      throws IOException {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("message", DataType.STRING)
        .addSingleValueDimension("geometry", DataType.BYTES)
        .addMultiValueDimension("vector", DataType.FLOAT)
        .addSingleValueDimension("partial", DataType.STRING)
        .addSingleValueDimension("untouched", DataType.INT)
        .addSingleValueDimension("fineGeometry", DataType.BYTES).build();
    FieldConfig message = new FieldConfig.Builder("message").withEncodingType(FieldConfig.EncodingType.DICTIONARY)
        .withCompressionCodec(CompressionCodec.SNAPPY).withIndexTypes(List.of(FieldConfig.IndexType.TEXT))
        .withProperties(Map.of(FieldConfig.RAW_INDEX_WRITER_VERSION, "4",
            FieldConfig.DERIVE_NUM_DOCS_PER_CHUNK_RAW_INDEX_KEY, "true",
            FieldConfig.IS_SEGMENT_PARTITIONED_COLUMN_KEY, "true", "futureProperty", "keep",
            FieldConfig.TEXT_INDEX_ENABLE_QUERY_CACHE, "true")).build();
    List<FieldConfig> originalFields = List.of(message,
        new FieldConfig.Builder("geometry").withIndexTypes(List.of(FieldConfig.IndexType.H3))
            .withProperties(Map.of("resolutions", "5")).build(),
        new FieldConfig.Builder("vector").withEncodingType(FieldConfig.EncodingType.RAW)
            .withIndexTypes(List.of(FieldConfig.IndexType.VECTOR))
            .withProperties(Map.of("vectorDimension", "3", "vectorDistanceFunction", "COSINE")).build(),
        new FieldConfig.Builder("partial").withEncodingType(FieldConfig.EncodingType.DICTIONARY)
            .withIndexes(JsonUtils.stringToJsonNode("{\"forward\":{\"encodingType\":\"RAW\","
                + "\"configs\":{\"future\":\"keep\"},\"futureProperty\":42}}"))
            .withProperties(Map.of(FieldConfig.RAW_INDEX_WRITER_VERSION, "2")).build(),
        new FieldConfig.Builder("untouched").build(),
        new FieldConfig.Builder("fineGeometry").withIndexTypes(List.of(FieldConfig.IndexType.H3))
            .withProperties(Map.of("resolutions", "15")).build());
    TableConfig table = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of("message")).setFieldConfigList(originalFields).build();
    Map<String, FieldIndexConfigs> before = FieldIndexConfigsUtil.createIndexConfigsByColName(table, schema);
    TableConfigUtils.validateUnresolved(table, schema, null, null, true);
    Map<String, FieldIndexConfigs> after = FieldIndexConfigsUtil.createIndexConfigsByColName(table, schema);
    for (String column : schema.getColumnNames()) {
      for (IndexType<?, ?, ?> index : IndexService.getInstance().getAllIndexes()) {
        assertEquals(after.get(column).getConfig(index), before.get(column).getConfig(index), column + "/" + index);
      }
    }
    TableConfig persisted = TableConfigSerDeUtils.fromZNRecord(TableConfigSerDeUtils.toZNRecord(table));
    assertEquals(StandardIndexes.h3().getConfig(persisted, schema).get("fineGeometry").getResolution()
        .getLowestResolution(), 15);
    FieldConfig migrated = table.getFieldConfigList().get(0);
    assertFalse(migrated.hasFieldLevelEncodingType());
    assertFalse(migrated.hasFieldLevelCompressionCodec());
    assertEquals(migrated.getIndexTypes(), List.of());
    assertEquals(migrated.getProperties().get("futureProperty"), "keep");
    assertEquals(migrated.getProperties().get(FieldConfig.IS_SEGMENT_PARTITIONED_COLUMN_KEY), "true");
    assertFalse(migrated.getProperties().containsKey(FieldConfig.RAW_INDEX_WRITER_VERSION));
    assertTrue(message.getProperties().containsKey(FieldConfig.RAW_INDEX_WRITER_VERSION));
    assertEquals((Object) table.getFieldConfigList().get(3).getIndexes(), originalFields.get(3).getIndexes());
    assertEquals(table.getFieldConfigList().get(4), originalFields.get(4));
    assertFalse(migrated.getIndexes().get("forward").has("targetDocsPerChunk"));
    String normalized = table.toJsonString();
    TableConfigUtils.validateUnresolved(table, schema, null, null, true);
    assertEquals(table.toJsonString(), normalized);

    FieldConfig disabled = new FieldConfig.Builder("untouched").withEncodingType(FieldConfig.EncodingType.RAW)
        .withProperties(Map.of(FieldConfig.FORWARD_INDEX_DISABLED, "true",
            FieldConfig.RAW_INDEX_WRITER_VERSION, "ignored-invalid-value")).build();
    table.setFieldConfigList(List.of(disabled));
    TableConfigUtils.validateUnresolved(table, schema, null, null, true);
    assertEquals(table.getFieldConfigList(), List.of(disabled));
    assertTrue(StandardIndexes.forward().getConfig(table, schema).get("untouched").isDisabled());
  }

  @Test
  // Exercise properties from legacy configs that are resolved when read from storage.
  @SuppressWarnings("removal")
  public void testMigrationPreservesLegacyPropertyTemplates()
      throws IOException {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("disabled", DataType.STRING).addSingleValueDimension("derive", DataType.STRING)
        .addSingleValueDimension("includeWords", DataType.STRING)
        .addSingleValueDimension("excludeWords", DataType.STRING)
        .build();
    FieldConfig disabled = new FieldConfig.Builder("disabled")
        .withProperties(Map.of(FieldConfig.FORWARD_INDEX_DISABLED, "${DISABLED:true}")).build();
    FieldConfig derive = new FieldConfig.Builder("derive").withEncodingType(FieldConfig.EncodingType.RAW)
        .withProperties(Map.of(FieldConfig.DERIVE_NUM_DOCS_PER_CHUNK_RAW_INDEX_KEY, "${DERIVE:true}")).build();
    FieldConfig includeWords = new FieldConfig.Builder("includeWords")
        .withIndexTypes(List.of(FieldConfig.IndexType.TEXT))
        .withProperties(Map.of(FieldConfig.TEXT_INDEX_STOP_WORD_INCLUDE_KEY, "a,${STOP_WORD}")).build();
    FieldConfig excludeWords = new FieldConfig.Builder("excludeWords")
        .withIndexTypes(List.of(FieldConfig.IndexType.TEXT))
        .withProperties(Map.of(FieldConfig.TEXT_INDEX_STOP_WORD_EXCLUDE_KEY, " $${STOP_WORD} ")).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(disabled, derive, includeWords, excludeWords)).build();
    TableConfig migrated = new TableConfig(tableConfig);
    TableConfigUtils.validateUnresolved(migrated, schema, null, null, true);
    TableConfig persisted = TableConfigSerDeUtils.fromZNRecord(TableConfigSerDeUtils.toZNRecord(migrated));
    for (boolean enabled : List.of(true, false)) {
      Map<String, String> overrides = enabled ? Map.of()
          : Map.of("DISABLED", "false", "DERIVE", "false", "STOP_WORD", "replacement");
      Map<String, ForwardIndexConfig> before = StandardIndexes.forward().getConfig(
          ConfigUtils.applyConfigWithEnvVariablesAndSystemProperties(overrides, tableConfig), schema);
      TableConfig resolved = ConfigUtils.applyConfigWithEnvVariablesAndSystemProperties(overrides, persisted);
      Map<String, ForwardIndexConfig> after = StandardIndexes.forward().getConfig(resolved, schema);
      assertEquals(after, before);
      assertEquals(after.get("disabled").isDisabled(), enabled);
      assertEquals(after.get("derive").isDeriveNumDocsPerChunk(), enabled);
      Map<String, TextIndexConfig> textConfigs = StandardIndexes.text().getConfig(resolved, schema);
      assertEquals(textConfigs.get("includeWords").getStopWordsInclude(), List.of("a", "${STOP_WORD}"));
      assertEquals(textConfigs.get("excludeWords").getStopWordsExclude(), List.of("$${STOP_WORD}"));
    }
  }

  @Test
  // Exercise legacy settings intentionally to verify compatibility.
  @SuppressWarnings({"deprecation", "removal"})
  public void testValidateFieldConfig() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:HOURS:EPOCH", "1:HOURS")
        .addSingleValueDimension("myCol1", DataType.STRING)
        .addMultiValueDimension("myCol2", DataType.INT)
        .addSingleValueDimension("intCol", DataType.INT)
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("myCol1"))
        .build();

    try {
      FieldConfig fieldConfig = fieldConfigWithForwardEncoding("myCol1", FieldConfig.EncodingType.RAW);
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("all nullable fields set for fieldConfig should pass", e);
    }

    FieldConfig legacyRaw = new FieldConfig.Builder("myCol1")
        .withEncodingType(FieldConfig.EncodingType.DICTIONARY)
        .withCompressionCodec(CompressionCodec.SNAPPY)
        .withProperties(Map.of(FieldConfig.RAW_INDEX_WRITER_VERSION, "4",
            FieldConfig.IS_SEGMENT_PARTITIONED_COLUMN_KEY, "true"))
        .build();
    tableConfig.setFieldConfigList(List.of(legacyRaw));
    TableConfigUtils.validate(tableConfig, schema);
    assertEquals(tableConfig.getFieldConfigList(), List.of(legacyRaw));
    // Serializer-injected DICTIONARY must still defer to a legacy no-dictionary setting.
    assertEquals(StandardIndexes.forward().getConfig(tableConfig, schema).get("myCol1").getEncodingType(),
        FieldConfig.EncodingType.RAW);

    // Tier overrides must continue overriding legacy base settings after a config update.
    FieldConfig tiered = new FieldConfig.Builder("myCol2").withEncodingType(FieldConfig.EncodingType.RAW)
        .withTierOverwrites(JsonUtils.newObjectNode().set("cold",
            JsonUtils.newObjectNode().put("encodingType", "DICTIONARY")))
        .build();
    tableConfig.setFieldConfigList(List.of(tiered));
    TableConfigUtils.validateUnresolved(tableConfig, schema, null, null, true);
    assertEquals(tableConfig.getFieldConfigList().get(0), tiered);
    assertEquals(StandardIndexes.forward().getConfig(
        TableConfigUtils.overwriteTableConfigForTier(tableConfig, "cold"), schema).get("myCol2").getEncodingType(),
        FieldConfig.EncodingType.DICTIONARY);

    try {
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol1", FieldConfig.EncodingType.RAW)
          .withIndexes(withForwardCompression(indexesWithForwardEncoding(FieldConfig.EncodingType.RAW),
              CompressionCodec.DELTADELTA))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should reject DELTADELTA on a STRING forward index");
    } catch (Exception e) {
      assertEquals(e.getMessage(),
          "Compression codec DELTADELTA can only be used on INT/LONG data types, found STRING for column: myCol1");
    }

    ObjectNode disabledForwardIndexes = JsonUtils.newObjectNode();
    disabledForwardIndexes.putObject("forward").put("disabled", true).put("compressionCodec", "DELTA");
    disabledForwardIndexes.putObject("inverted");
    TableConfig disabledForward = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(new FieldConfig.Builder("myCol1").withIndexes(disabledForwardIndexes).build()))
        .build();
    TableConfigUtils.validateUnresolved(disabledForward, schema, null, null, false);

    try {
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol2", FieldConfig.EncodingType.RAW)
          .withIndexes(withForwardCompression(indexesWithForwardEncoding(FieldConfig.EncodingType.RAW),
              CompressionCodec.DELTADELTA))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      assertEquals(e.getMessage(),
          "Compression codec DELTADELTA can only be used on single-value columns, found multi-value column: myCol2");
    }

    try {
      FieldConfig fieldConfig = fieldConfigWithForwardEncoding("myCol1", FieldConfig.EncodingType.DICTIONARY);
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail when forward DICTIONARY encoding conflicts with noDictionaryColumns");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Dictionary must be enabled for dictionary-encoded forward index column: myCol1");
    }

    // FST on RAW column is valid when explicit dictionary config is provided in indexes
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    ObjectNode rawFstIndexes = JsonUtils.newObjectNode();
    rawFstIndexes.set("dictionary", JsonUtils.newObjectNode());
    FieldConfig rawFstFieldConfig = new FieldConfig.Builder("myCol1")
        .withIndexes(withForwardEncoding(rawFstIndexes, FieldConfig.EncodingType.RAW))
        .withIndexTypes(Arrays.asList(FieldConfig.IndexType.FST))
        .build();
    tableConfig.setFieldConfigList(Arrays.asList(rawFstFieldConfig));
    TableConfigUtils.validate(tableConfig, schema);

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    try {
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol2", FieldConfig.EncodingType.DICTIONARY)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.FST))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail since FST index is enabled on multi value column");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Cannot create FST index on multi-value column: myCol2");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    try {
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("intCol", FieldConfig.EncodingType.DICTIONARY)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.FST))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail since FST index is enabled on non String column");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Cannot create FST index on column: intCol of stored type other than STRING");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("myCol2", "intCol"))
        .build();
    try {
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("intCol", FieldConfig.EncodingType.RAW)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.TEXT))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail since TEXT index is enabled on non String column");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Cannot create TEXT index on column: intCol of stored type other than STRING");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("myCol1"))
        .build();
    try {
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol21", FieldConfig.EncodingType.RAW)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.FST))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail since field name is not present in schema");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Failed to find column: myCol21 in schema");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    try {
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("intCol", FieldConfig.EncodingType.DICTIONARY)
          .withIndexTypes(List.of())
          .withIndexes(withForwardCompression(indexesWithForwardEncoding(FieldConfig.EncodingType.DICTIONARY),
              CompressionCodec.SNAPPY))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail since dictionary encoding does not support compression codec SNAPPY");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Compression codec: SNAPPY is not applicable to dictionary encoded column: intCol");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    try {
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("intCol", FieldConfig.EncodingType.RAW)
          .withIndexTypes(List.of())
          .withIndexes(withForwardCompression(indexesWithForwardEncoding(FieldConfig.EncodingType.RAW),
              CompressionCodec.MV_ENTRY_DICT))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail since raw encoding does not support compression codec MV_ENTRY_DICT");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Compression codec: MV_ENTRY_DICT is not applicable to raw column: intCol");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("myCol1"))
        .build();
    try {
      // Enable forward index disabled flag for a raw column. This should succeed as though the forward index cannot
      // be rebuilt without a dictionary, the constraint to have a dictionary has been lifted.
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol1", FieldConfig.EncodingType.RAW)
          .withIndexes(indexesWithDisabledForwardIndex(FieldConfig.EncodingType.RAW))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Validation should pass since forward index can be disabled for a column without a dictionary");
    }

    try {
      // Enable forward index disabled flag for a column without inverted index. This should succeed as though the
      // forward index cannot be rebuilt without an inverted index, the constraint to have an inverted index has been
      // lifted.
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol2", FieldConfig.EncodingType.DICTIONARY)
          .withIndexes(indexesWithDisabledForwardIndex(FieldConfig.EncodingType.DICTIONARY))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Validation should pass since forward index can be disabled for a column without an inverted index");
    }

    try {
      // Enable forward index disabled flag for a column and verify that dictionary override options are not set.
      tableConfig.getIndexingConfig().setOptimizeDictionaryForMetrics(true);
      tableConfig.getIndexingConfig().setOptimizeDictionaryForMetrics(true);
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Dictionary override optimization options (OptimizeDictionary, "
          + "optimizeDictionaryForMetrics) not supported with forward index disabled for column: myCol2");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("myCol1"))
        .setInvertedIndexColumns(Arrays.asList("myCol2"))
        .build();
    try {
      // Enable forward index disabled flag for a column with inverted index
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol2", FieldConfig.EncodingType.DICTIONARY)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.INVERTED))
          .withIndexes(indexesWithDisabledForwardIndex(FieldConfig.EncodingType.DICTIONARY))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should not fail as myCol2 has forward index disabled but inverted index enabled");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(List.of("myCol2"))
        .setInvertedIndexColumns(List.of("myCol1"))
        .setSortedColumn("myCol1")
        .build();
    try {
      // Enable forward index disabled flag for a column with inverted index and is sorted
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol1", FieldConfig.EncodingType.DICTIONARY)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.INVERTED))
          .withIndexes(indexesWithDisabledForwardIndex(FieldConfig.EncodingType.DICTIONARY))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should not fail for myCol1 with forward index disabled but is sorted, this is a no-op");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("myCol1"))
        .setInvertedIndexColumns(Arrays.asList("myCol2"))
        .setRangeIndexColumns(Arrays.asList("myCol2"))
        .build();
    try {
      // Enable forward index disabled flag for a multi-value column with inverted index and range index
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol2", FieldConfig.EncodingType.DICTIONARY)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.INVERTED, FieldConfig.IndexType.RANGE))
          .withIndexes(indexesWithDisabledForwardIndex(FieldConfig.EncodingType.DICTIONARY))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for MV myCol2 with forward index disabled but has range and inverted index");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Feature not supported for multi-value columns with range index. "
          + "Cannot disable forward index for column: myCol2. Disable range index on this column to use this feature.");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(Arrays.asList("myCol1"))
        .setRangeIndexColumns(Arrays.asList("myCol1"))
        .build();
    try {
      // Enable forward index disabled flag for a singe-value column with inverted index and range index v1
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol1", FieldConfig.EncodingType.DICTIONARY)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.INVERTED, FieldConfig.IndexType.RANGE))
          .withIndexes(indexesWithDisabledForwardIndex(FieldConfig.EncodingType.DICTIONARY))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      tableConfig.getIndexingConfig().setRangeIndexVersion(1);
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for SV myCol1 with forward index disabled but has range v1 and inverted index");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Feature not supported for single-value columns with range index version "
          + "< 2. Cannot disable forward index for column: myCol1. Either disable range index or create range index "
          + "with version >= 2 to use this feature.");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("myCol2"))
        .setInvertedIndexColumns(Arrays.asList("myCol2"))
        .build();
    try {
      // Enable forward index disabled flag for a column with inverted index and disable dictionary
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol2", FieldConfig.EncodingType.RAW)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.INVERTED))
          .withIndexes(indexesWithDisabledForwardIndex(FieldConfig.EncodingType.RAW))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should not be able to disable dictionary but keep inverted index");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Cannot create inverted index on column: myCol2 without dictionary");
    }

    // FieldConfig with encoding=RAW + INVERTED: dictionary is auto-enabled (INVERTED requires it),
    // producing a shared-dict + RAW forward index. No validation error expected.
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    {
      FieldConfig fieldConfig = fieldConfigBuilderWithForwardEncoding("myCol2", FieldConfig.EncodingType.RAW)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.INVERTED))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("myCol2"))
        .build();
    try {
      // Enable forward index disabled flag for a column with FST index and disable dictionary
      FieldConfig fieldConfigWithFst = fieldConfigBuilderWithForwardEncoding("myCol2", FieldConfig.EncodingType.RAW)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.FST))
          .withIndexes(indexesWithDisabledForwardIndex(FieldConfig.EncodingType.RAW))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfigWithFst));
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should not be able to disable dictionary but keep FST index");
    } catch (Exception e) {
      // FST requires dictionary; validation may catch dictionary-required or FST-specific error
      assertTrue(e.getMessage().contains("require a dictionary")
              || e.getMessage().contains("without dictionary"),
          "Expected dictionary-related error but got: " + e.getMessage());
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("intCol"))
        .setRangeIndexColumns(Arrays.asList("intCol"))
        .build();
    try {
      // Enable forward index disabled flag for a column with FST index and disable dictionary
      FieldConfig fieldConfigWithRange = fieldConfigBuilderWithForwardEncoding("intCol", FieldConfig.EncodingType.RAW)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.RANGE))
          .withIndexes(indexesWithDisabledForwardIndex(FieldConfig.EncodingType.RAW))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(fieldConfigWithRange));
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Range index with forward index disabled no dictionary column is allowed");
    }

    // Disabling forward index for realtime table will make the validation failed.
    Map<String, String> streamConfigs = getStreamConfigs();
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setStreamConfigs(streamConfigs)
        .build();
    try {
      // Enable forward index disabled flag for a column with inverted index index and disable dictionary
      ObjectNode indexes = JsonUtils.newObjectNode();
      indexes.set("dictionary", JsonUtils.newObjectNode());
      FieldConfig realtimeFieldConfig = new FieldConfig.Builder("intCol")
          .withIndexes(withForwardDisabled(withForwardEncoding(indexes, FieldConfig.EncodingType.RAW)))
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.INVERTED))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(realtimeFieldConfig));
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Cannot disable forward index for column: intCol, as the table type is REALTIME");
    }

    // Inverted index on a RAW column auto-enables the dictionary (see DictionaryIndexType.fromFieldConfigs)
    // and validation passes — the runtime builds a shared-dict + RAW forward index.
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    {
      FieldConfig rawInvertedConfig = fieldConfigBuilderWithForwardEncoding("intCol", FieldConfig.EncodingType.RAW)
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.INVERTED))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(rawInvertedConfig));
      TableConfigUtils.validate(tableConfig, schema);
    }

    // Validate that inverted index on RAW column WITH explicit dictionary passes validation
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    try {
      ObjectNode dictIndexes = JsonUtils.newObjectNode();
      dictIndexes.set("dictionary", JsonUtils.newObjectNode());
      FieldConfig rawInvertedWithDictConfig = new FieldConfig.Builder("intCol")
          .withIndexes(withForwardEncoding(dictIndexes, FieldConfig.EncodingType.RAW))
          .withIndexTypes(Arrays.asList(FieldConfig.IndexType.INVERTED))
          .build();
      tableConfig.setFieldConfigList(Arrays.asList(rawInvertedWithDictConfig));
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should pass since inverted index has explicit dictionary config, but got: " + e.getMessage());
    }
  }

  @Test
  public void testCodecSpecTableConfigValidation() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("intCol", DataType.INT)
        .addSingleValueDimension("longCol", DataType.LONG)
        .addSingleValueDimension("stringCol", DataType.STRING)
        .addMultiValueDimension("mvIntCol", DataType.INT)
        .build();

    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    tableConfig.setFieldConfigList(List.of(
        fieldConfigWithCodecSpec("intCol", FieldConfig.EncodingType.RAW, "DELTA,LZ4"),
        fieldConfigWithCodecSpec("longCol", FieldConfig.EncodingType.RAW, "ZSTD(3)")));
    TableConfigUtils.validate(tableConfig, schema);
    // Chained value transforms, a value transform feeding a packing transform, and transform chains on LONG.
    assertCodecSpecValidationPasses(schema, "intCol", "DELTA,ZSTD(3)");
    assertCodecSpecValidationPasses(schema, "intCol", "DELTA,DELTADELTA,LZ4");
    assertCodecSpecValidationPasses(schema, "intCol", "DELTA,T64,LZ4");
    assertCodecSpecValidationPasses(schema, "longCol", "DELTADELTA,LZ4");

    assertCodecSpecValidationFails(schema, "intCol", FieldConfig.EncodingType.RAW, "LZ4,UNKNOWN", "Unknown codec");
    assertCodecSpecValidationFails(schema, "intCol", FieldConfig.EncodingType.RAW, "LZ4,DELTA",
        "all transforms must precede any compression stage");
    // T64 output is not a typed value array, so a value transform cannot follow it.
    assertCodecSpecValidationFails(schema, "intCol", FieldConfig.EncodingType.RAW, "T64,DELTA,LZ4",
        "must operate on column values");
    // Every codecSpec, compression-only or transform, uses the V7 writer, which only supports single-value
    // INT/LONG columns.
    assertCodecSpecValidationFails(schema, "mvIntCol", FieldConfig.EncodingType.RAW, "LZ4",
        "only supports single-value columns");
    assertCodecSpecValidationFails(schema, "mvIntCol", FieldConfig.EncodingType.RAW, "DELTA,LZ4",
        "only supports single-value columns");
    assertCodecSpecValidationFails(schema, "stringCol", FieldConfig.EncodingType.RAW, "SNAPPY",
        "only supports INT and LONG columns");
    assertCodecSpecChunkSizeValidationFails(schema, -1, "numDocsPerChunk must be positive");
    assertCodecSpecChunkSizeValidationFails(schema, 16_777_217, "exceeds V7 limit");

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    tableConfig.setFieldConfigList(
        List.of(fieldConfigWithCodecSpec("intCol", FieldConfig.EncodingType.DICTIONARY, "LZ4")));
    TableConfig dictionaryTableConfig = tableConfig;
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(dictionaryTableConfig, schema));
    assertEquals(exception.getMessage(), "Failed to create FieldIndexConfigs");
    assertEquals(Throwables.getRootCause(exception).getMessage(), "codecSpec requires RAW forward-index encoding");

    ObjectNode disabledForward = JsonUtils.newObjectNode();
    disabledForward.put("encodingType", FieldConfig.EncodingType.RAW.name());
    disabledForward.put("disabled", true);
    disabledForward.put("codecSpec", "LZ4");
    ObjectNode disabledIndexes = JsonUtils.newObjectNode();
    disabledIndexes.set("forward", disabledForward);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    tableConfig.setFieldConfigList(List.of(new FieldConfig.Builder("intCol")
        .withIndexes(disabledIndexes)
        .build()));
    TableConfig disabledTableConfig = tableConfig;
    exception = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(disabledTableConfig, schema));
    assertTrue(exception.getMessage().contains("codecSpec cannot be configured when the forward index is disabled"),
        exception.getMessage());
  }

  private static void assertCodecSpecValidationPasses(Schema schema, String column, String codecSpec) {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    tableConfig.setFieldConfigList(List.of(fieldConfigWithCodecSpec(column, FieldConfig.EncodingType.RAW, codecSpec)));
    TableConfigUtils.validate(tableConfig, schema);
  }

  private static void assertCodecSpecValidationFails(Schema schema, String column,
      FieldConfig.EncodingType encodingType, String codecSpec, String expectedMessage) {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    tableConfig.setFieldConfigList(List.of(fieldConfigWithCodecSpec(column, encodingType, codecSpec)));
    Exception exception = expectThrows(Exception.class, () -> TableConfigUtils.validate(tableConfig, schema));
    assertTrue(exception.getMessage().contains(expectedMessage), exception.getMessage());
  }

  private static FieldConfig fieldConfigWithCodecSpec(String column, FieldConfig.EncodingType encodingType,
      String codecSpec) {
    return fieldConfigWithCodecSpec(column, encodingType, codecSpec, null);
  }

  private static void assertCodecSpecChunkSizeValidationFails(Schema schema, int targetDocsPerChunk,
      String expectedMessage) {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    tableConfig.setFieldConfigList(List.of(
        fieldConfigWithCodecSpec("intCol", FieldConfig.EncodingType.RAW, "LZ4", targetDocsPerChunk)));
    Exception exception = expectThrows(Exception.class, () -> TableConfigUtils.validate(tableConfig, schema));
    assertTrue(exception.getMessage().contains(expectedMessage), exception.getMessage());
  }

  private static FieldConfig fieldConfigWithCodecSpec(String column, FieldConfig.EncodingType encodingType,
      String codecSpec, @Nullable Integer targetDocsPerChunk) {
    ObjectNode forward = JsonUtils.newObjectNode();
    forward.put("encodingType", encodingType.name());
    forward.put("codecSpec", codecSpec);
    if (targetDocsPerChunk != null) {
      forward.put("targetDocsPerChunk", targetDocsPerChunk);
    }
    ObjectNode indexes = JsonUtils.newObjectNode();
    indexes.set("forward", forward);
    return new FieldConfig.Builder(column)
        .withIndexes(indexes)
        .build();
  }

  @Test
  public void testValidateFieldConfigDuplicateColumnName() {
    final Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol1", DataType.STRING)
        .build();
    final TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(TABLE_NAME).build();

    final FieldConfig fc1 = fieldConfigWithForwardEncoding("myCol1", FieldConfig.EncodingType.RAW);
    final FieldConfig fc2 = fieldConfigWithForwardEncoding("myCol1", FieldConfig.EncodingType.RAW);
    tableConfig.setFieldConfigList(Arrays.asList(fc1, fc2));

    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for duplicate FieldConfig column name");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Duplicate FieldConfig for column: myCol1");
    }
  }

  @Test
  public void testValidateFieldConfigDuplicateColumnNameDifferentEncoding() {
    final Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol1", DataType.STRING)
        .build();
    final TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(TABLE_NAME).build();

    final FieldConfig fc1 = fieldConfigWithForwardEncoding("myCol1", FieldConfig.EncodingType.RAW);
    final FieldConfig fc2 = fieldConfigWithForwardEncoding("myCol1", FieldConfig.EncodingType.DICTIONARY);
    tableConfig.setFieldConfigList(Arrays.asList(fc1, fc2));

    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for duplicate FieldConfig column name even with different encoding");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Duplicate FieldConfig for column: myCol1");
    }
  }

  @Test
  public void testValidateFieldConfigDuplicateColumnNameWithIndexes()
      throws Exception {
    final Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol1", DataType.STRING)
        .build();
    final TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(TABLE_NAME).build();

    final ObjectNode indexes = JsonNodeFactory.instance.objectNode();
    indexes.set("forward", JsonNodeFactory.instance.objectNode().put("compressionCodec", "ZSTANDARD"));
    final FieldConfig fc1 = new FieldConfig.Builder("myCol1")
        .withIndexes(withForwardEncoding(indexes, FieldConfig.EncodingType.RAW))
        .build();
    final FieldConfig fc2 = fieldConfigWithForwardEncoding("myCol1", FieldConfig.EncodingType.RAW);
    tableConfig.setFieldConfigList(Arrays.asList(fc1, fc2));

    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for duplicate FieldConfig column name");
    } catch (Exception e) {
      assertEquals(e.getMessage(), "Duplicate FieldConfig for column: myCol1");
    }
  }

  @Test
  public void testValidateFieldConfigNoDuplicates() {
    final Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol1", DataType.STRING)
        .addSingleValueDimension("myCol2", DataType.INT)
        .build();
    final TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(TABLE_NAME).build();

    final FieldConfig fc1 = fieldConfigWithForwardEncoding("myCol1", FieldConfig.EncodingType.RAW);
    final FieldConfig fc2 = fieldConfigWithForwardEncoding("myCol2", FieldConfig.EncodingType.DICTIONARY);
    tableConfig.setFieldConfigList(Arrays.asList(fc1, fc2));

    try {
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should not fail for distinct column names", e);
    }
  }

  @Test
  public void testValidateFieldConfigSingleEntry() {
    final Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol1", DataType.STRING)
        .build();
    final TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(TABLE_NAME).build();

    final FieldConfig fc1 = fieldConfigWithForwardEncoding("myCol1", FieldConfig.EncodingType.RAW);
    tableConfig.setFieldConfigList(Arrays.asList(fc1));

    try {
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should not fail for single FieldConfig entry", e);
    }
  }

  @Test
  public void testValidateNullValueVectorBackfill()
      throws Exception {
    // Valid: opting a scalar column into null value vector backfill (indexes.null.backfill) passes validation.
    Schema scalarSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("intCol", DataType.INT)
        .build();
    FieldConfig scalarFieldConfig = new FieldConfig.Builder("intCol")
        .withIndexes(JsonUtils.stringToJsonNode("{\"null\": {\"backfill\": true}}"))
        .build();
    TableConfig scalarTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNullHandlingEnabled(true)
        .setFieldConfigList(List.of(scalarFieldConfig))
        .build();
    TableConfigUtils.validate(scalarTableConfig, scalarSchema);

    // Invalid: opting a MAP column into backfill is rejected with a clear message.
    Schema mapSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    mapSchema.addField(new ComplexFieldSpec("mapCol", DataType.MAP, true, Map.of(
        "key", new DimensionFieldSpec("key", DataType.STRING, true),
        "value", new DimensionFieldSpec("value", DataType.INT, true)
    )));
    FieldConfig mapFieldConfig = new FieldConfig.Builder("mapCol")
        .withIndexes(JsonUtils.stringToJsonNode("{\"null\": {\"backfill\": true}}"))
        .build();
    TableConfig mapTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNullHandlingEnabled(true)
        .setFieldConfigList(List.of(mapFieldConfig))
        .build();
    IllegalStateException e =
        expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(mapTableConfig, mapSchema));
    assertTrue(e.getMessage().contains("Null value vector backfill is not supported"),
        "Unexpected validation failure: " + e.getMessage());
  }

  @Test
  public void testValidateNullValueVectorBackfillOnTimeColumn()
      throws Exception {
    FieldConfig timeFieldConfig = new FieldConfig.Builder(TIME_COLUMN)
        .withIndexes(JsonUtils.stringToJsonNode("{\"null\": {\"backfill\": true}}"))
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setNullHandlingEnabled(true)
        .setFieldConfigList(List.of(timeFieldConfig))
        .build();

    // Invalid: the default default null value (Long.MIN_VALUE) is outside the valid time range, so ingestion stores the
    // current time for null values and a backfill scan could never match it.
    Schema defaultDefaultSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    IllegalStateException e =
        expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableConfig, defaultDefaultSchema));
    assertTrue(e.getMessage().contains("Null value vector backfill is not supported for time column"),
        "Unexpected validation failure: " + e.getMessage());

    // Valid: an explicit in-range default null value is stored as-is for null values, so backfill can match it.
    Schema inRangeDefaultSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS", 1600000000000L, null)
        .build();
    TableConfigUtils.validate(tableConfig, inRangeDefaultSchema);
  }

  @Test
  public void testValidateBFOnBoolean() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.BOOLEAN)
        .addSingleValueDimension("mycol2", DataType.STRING)
        .build();

    TableConfig tableconfig1 = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setBloomFilterColumns(Arrays.asList("mycol"))
        .build();
    assertThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableconfig1, schema));

    TableConfig tableconfig2 = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).build();
    tableconfig2.getIndexingConfig()
        .setBloomFilterConfigs(Map.of("myCol", new BloomFilterConfig(0.01, 1000, true)));
    assertThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableconfig2, schema));

    TableConfig tableconfig3 = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).build();
    ObjectNode indexesNode = JsonNodeFactory.instance.objectNode();
    indexesNode.putObject("bloom");
    FieldConfig fieldConfig = new FieldConfig.Builder("MyCol").withIndexes(indexesNode).build();
    tableconfig3.setFieldConfigList(Arrays.asList(fieldConfig));
    assertThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableconfig3, schema));
  }

  @Test
  public void testValidateIndexingConfig() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addSingleValueDimension("bytesCol", DataType.BYTES)
        .addSingleValueDimension("intCol", DataType.INT)
        .addSingleValueDimension("bigDecimalCol", DataType.BIG_DECIMAL)
        .addMultiValueDimension("multiValCol", DataType.STRING)
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setBloomFilterColumns(Arrays.asList("myCol2"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid Bloom filter column name");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(Arrays.asList(""))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(Arrays.asList("myCol2"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid Inverted Index column name");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList(""))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(Arrays.asList("myCol2"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid No Dictionary column name");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setOnHeapDictionaryColumns(Arrays.asList(""))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setOnHeapDictionaryColumns(Arrays.asList("myCol2"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid On Heap Dictionary column name");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setRangeIndexColumns(Arrays.asList(""))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setRangeIndexColumns(Arrays.asList("myCol2"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid Range Index column name");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setSortedColumn("").build();
    TableConfigUtils.validate(tableConfig, schema);

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setSortedColumn("myCol2").build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid Sorted column name");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setVarLengthDictionaryColumns(Arrays.asList(""))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setVarLengthDictionaryColumns(Arrays.asList("myCol2"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid Var Length Dictionary column name");
    } catch (Exception e) {
      // expected
    }

    ColumnPartitionConfig columnPartitionConfig = new ColumnPartitionConfig("Murmur", 4);
    Map<String, ColumnPartitionConfig> partitionConfigMap = new HashMap<>();
    partitionConfigMap.put("myCol2", columnPartitionConfig);
    SegmentPartitionConfig partitionConfig = new SegmentPartitionConfig(partitionConfigMap);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(partitionConfig)
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid Segment Partition column name");
    } catch (Exception e) {
      // expected
    }

    // Although this config makes no sense, it should pass the validation phase
    StarTreeIndexConfig starTreeIndexConfig =
        new StarTreeIndexConfig(List.of("myCol"), List.of("myCol"), List.of("SUM__myCol"), null, 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should not fail for valid StarTreeIndex config column name");
    }

    // Test using * as the column for the COUNT aggregation
    starTreeIndexConfig =
        new StarTreeIndexConfig(List.of("myCol"), List.of("myCol"), List.of("COUNT__*"), null, 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should not fail for valid StarTreeIndex function column pair with COUNT__*");
    }

    // Test using * as the column for a non-COUNT aggregation
    starTreeIndexConfig =
        new StarTreeIndexConfig(List.of("myCol"), List.of("myCol"), List.of("SUM__*"), null, 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should not fail for invalid StarTreeIndex function column pair with SUM__*");
    } catch (Exception e) {
      // expected
    }

    starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol2"), List.of("myCol"), List.of("SUM__myCol"), null, 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid StarTreeIndex config column name in dimension split order");
    } catch (Exception e) {
      // expected
    }

    starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), List.of("myCol2"), List.of("SUM__myCol"), null, 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid StarTreeIndex config column name in skip star node for dimension");
    } catch (Exception e) {
      // expected
    }

    starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), List.of("myCol"), List.of("SUM__myCol2"), null, 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid StarTreeIndex config column name in function column pair");
    } catch (Exception e) {
      // expected
    }

    starTreeIndexConfig =
        new StarTreeIndexConfig(List.of("myCol"), null, null, List.of(new StarTreeAggregationConfig("myCol2", "SUM")),
            1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid StarTreeIndex config column name in aggregation config");
    } catch (Exception e) {
      // expected
    }

    starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), null, List.of("SUM__myCol"),
        List.of(new StarTreeAggregationConfig("myCol", "SUM")), 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid StarTreeIndex config with both function column pair and aggregation config");
    } catch (Exception e) {
      // expected
    }

    starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), null, null,
        List.of(new StarTreeAggregationConfig("*", "COUNT")), 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should not fail for valid StarTreeIndex config with aggregation config for COUNT on '*' column");
    }

    starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), null, null,
        List.of(new StarTreeAggregationConfig("*", "SUM")), 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid StarTreeIndex config with aggregation config for SUM on '*' column");
    } catch (Exception e) {
      // expected
    }

    starTreeIndexConfig =
        new StarTreeIndexConfig(List.of("multiValCol"), List.of("multiValCol"), List.of("SUM__multiValCol"), null, 1);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for multi-value column name in StarTreeIndex config");
    } catch (Exception e) {
      // expected
    }

    FieldConfig fieldConfig = new FieldConfig("myCol2", null, List.of(), null, null);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(Arrays.asList(fieldConfig))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid column name in Field Config List");
    } catch (Exception e) {
      // expected
    }

    List<String> columnList = Arrays.asList("myCol");
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNoDictionaryColumns(columnList)
        .setInvertedIndexColumns(columnList)
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for valid column name in both no dictionary and inverted index column config");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setJsonIndexColumns(Arrays.asList("non-existent-column"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for non existent column in Json index config");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setJsonIndexColumns(Arrays.asList("intCol"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for Json index defined on non string column");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setJsonIndexColumns(Arrays.asList("multiValCol"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for Json index defined on multi-value column");
    } catch (Exception e) {
      // expected
    }

    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setRangeIndexColumns(columnList).build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should work for range index defined on dictionary encoded string column");
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setRangeIndexColumns(columnList)
        .setNoDictionaryColumns(columnList)
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for range index defined on non numeric/no-dictionary column");
    } catch (Exception e) {
      // Expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setVarLengthDictionaryColumns(Arrays.asList("myCol", "bytesCol", "bigDecimalCol", "multiValCol"))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setVarLengthDictionaryColumns(Arrays.asList("intCol"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for Var length dictionary defined for fixed-width column");
    } catch (Exception e) {
      // expected
    }

    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setJsonIndexColumns(Arrays.asList("multiValCol"))
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for Json Index defined on a multi value column");
    } catch (Exception e) {
      // expected
    }
  }

  @Test
  public void testValidateStarTreeIndexWithTimestampIndexDerivedColumns() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime("OrderDate", DataType.TIMESTAMP, "TIMESTAMP", "1:MILLISECONDS")
        .addMetric("value", DataType.LONG)
        .build();

    // Derived TIMESTAMP-index columns ($OrderDate$DAY, ...) are declared via TimestampConfig granularities and are
    // materialized only at segment generation time, so they are absent from the schema here. The star-tree config
    // referencing them in dimensionsSplitOrder must still validate.
    FieldConfig timestampFieldConfig = new FieldConfig.Builder("OrderDate").withTimestampConfig(
        new TimestampConfig(List.of(TimestampIndexGranularity.DAY, TimestampIndexGranularity.WEEK,
            TimestampIndexGranularity.MONTH))).build();
    StarTreeIndexConfig starTreeIndexConfig = new StarTreeIndexConfig(
        List.of("$OrderDate$DAY", "$OrderDate$WEEK", "$OrderDate$MONTH"), null, List.of("COUNT__*"), null, 10000);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(timestampFieldConfig))
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // A derived-looking column whose granularity was NOT declared in TimestampConfig must still be rejected.
    StarTreeIndexConfig undeclaredGranularity = new StarTreeIndexConfig(
        List.of("$OrderDate$HOUR"), null, List.of("COUNT__*"), null, 10000);
    TableConfig invalidTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(timestampFieldConfig))
        .setStarTreeIndexConfigs(List.of(undeclaredGranularity))
        .build();
    try {
      TableConfigUtils.validate(invalidTableConfig, schema);
      fail("Should fail for star-tree dimension referencing an undeclared timestamp-index granularity");
    } catch (Exception e) {
      // expected
    }
  }

  @Test
  public void testValidateStarTreeIndexDuplicateFunctionColumnPair() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addSingleValueDimension("bytesCol", DataType.BYTES)
        .addSingleValueDimension("intCol", DataType.INT)
        .addMultiValueDimension("multiValCol", DataType.STRING)
        .build();

    StarTreeIndexConfig starTreeIndexConfig =
        new StarTreeIndexConfig(List.of("myCol"), List.of("myCol"), List.of("SUM__myCol", "SUM__myCol"), null, 1);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    IllegalStateException e =
        expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableConfig, schema));
    assertTrue(e.getMessage().contains("Duplicate function column pair"));

    starTreeIndexConfig =
        new StarTreeIndexConfig(List.of("myCol"), List.of("myCol"), List.of("DISTINCTCOUNTHLL__myCol"), List.of(
            new StarTreeAggregationConfig("myCol", "DISTINCTCOUNTHLL", Map.of(Constants.HLL_LOG2M_KEY, 16), null, null,
                null, null, null)), 1);
    TableConfig tableConfig2 = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    e = expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableConfig2, schema));
    assertEquals(e.getMessage(),
        "Either 'functionColumnPairs' or 'aggregationConfigs' must be specified, but not both");

    starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), List.of("myCol"), null, List.of(
        new StarTreeAggregationConfig("myCol", "DISTINCTCOUNTHLL", Map.of(Constants.HLL_LOG2M_KEY, 16), null, null,
            null, null, null),
        new StarTreeAggregationConfig("myCol", "DISTINCTCOUNTHLL", Map.of(Constants.HLL_LOG2M_KEY, 8), null, null, null,
            null, null)), 1);
    TableConfig tableConfig3 = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    e = expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableConfig3, schema));
    assertTrue(e.getMessage().contains("Duplicate function column pair"));
  }

  @Test
  public void testValidateStarTreeIndexFunctionParameters() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .build();

    StarTreeIndexConfig starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), null, null, List.of(
        new StarTreeAggregationConfig("myCol", "DISTINCTCOUNTHLLPLUS",
            Map.of(Constants.HLLPLUS_ULL_P_KEY, 12, Constants.HLLPLUS_SP_KEY, 25), null, null, null, null, null)), 1);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), null, null, List.of(
        new StarTreeAggregationConfig("myCol", "DISTINCTCOUNTHLLPLUS",
            Map.of(Constants.HLLPLUS_ULL_P_KEY, 12, Constants.HLLPLUS_SP_KEY, 26), null, null, null, null, null)), 1);
    TableConfig invalidSpTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    IllegalStateException e =
        expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(invalidSpTableConfig, schema));
    assertTrue(e.getMessage().contains("Invalid function parameters in StarTreeIndex config"));
  }

  @Test
  public void testValidateRetentionConfig() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setRetentionTimeUnit("hours")
        .setRetentionTimeValue("24")
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
    } catch (Exception e) {
      fail("Should not fail for valid retention time unit value");
    }

    tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).setRetentionTimeUnit("abc").build();
    try {
      TableConfigUtils.validate(tableConfig, schema);
      fail("Should fail for invalid retention time unit value");
    } catch (Exception e) {
      // expected
    }
  }

  @DataProvider
  public Object[][] retentionTableTypes() {
    return new Object[][]{{TableType.OFFLINE}, {TableType.REALTIME}};
  }

  @Test(dataProvider = "retentionTableTypes")
  public void testValidateRetentionSize(TableType tableType) {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    TableConfigBuilder builder = new TableConfigBuilder(tableType).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN);
    if (tableType == TableType.REALTIME) {
      builder.setStreamConfigs(getStreamConfigs());
    }

    // Size retention is optional and does not require time retention.
    TableConfigUtils.validate(builder.build(), schema);
    for (String retentionSize : List.of("1", "1B", "100G", "1.5gB")) {
      TableConfigUtils.validate(builder.setRetentionSize(retentionSize).build(), schema);
    }

    // The two retention policies can be configured together.
    TableConfigUtils.validate(builder.setRetentionTimeUnit("DAYS").setRetentionTimeValue("7").build(), schema);
  }

  @Test(dataProvider = "retentionTableTypes")
  public void testRejectInvalidRetentionSize(TableType tableType) {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    TableConfigBuilder builder = new TableConfigBuilder(tableType).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN);
    if (tableType == TableType.REALTIME) {
      builder.setStreamConfigs(getStreamConfigs());
    }

    for (String retentionSize : List.of("", " ", "0", "0G", "0.5B", "-1", "-1G", "100GBB", "abc")) {
      TableConfig tableConfig = builder.setRetentionSize(retentionSize).build();
      IllegalStateException e =
          expectThrows(IllegalStateException.class, () -> TableConfigUtils.validate(tableConfig, schema));
      assertTrue(e.getMessage().contains("invalid retention size: " + retentionSize), e.getMessage());
    }
  }

  @Test
  public void testValidateDedupConfig() {
    TableConfig validTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setDedupConfig(new DedupConfig())
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    Schema validSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    TableConfigUtils.validateDedupConfig(validTableConfig, validSchema);

    // OFFLINE table should fail because dedup is not yet supported for offline tables
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setDedupConfig(new DedupConfig()).setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateDedupConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Dedup is not supported for OFFLINE table. Only upsert is supported for OFFLINE"
          + " table");
    }

    Schema schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("myCol", DataType.STRING).build();
    try {
      TableConfigUtils.validateDedupConfig(validTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Upsert/Dedup table must have primary key columns in the schema");
    }

    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addMultiValueDimension("myCol", DataType.STRING)
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    try {
      TableConfigUtils.validateDedupConfig(validTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Upsert/Dedup primary key column: myCol cannot be of multi-value type");
    }

    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setDedupConfig(new DedupConfig())
        .build();
    try {
      TableConfigUtils.validateDedupConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "Upsert/Dedup table must use strict replica-group (i.e. strictReplicaGroup) based routing");
    }

    StarTreeIndexConfig starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), null,
        List.of(new AggregationFunctionColumnPair(AggregationFunctionType.COUNT, "myCol").toColumnName()), null, 10);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setDedupConfig(new DedupConfig())
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    TableConfigUtils.validateDedupConfig(tableConfig, validSchema);

    // Valid TIMESTAMP dedupTimeColumn
    DedupConfig dedupConfig = new DedupConfig();
    dedupConfig.setMetadataTTL(10);
    dedupConfig.setDedupTimeColumn(TIME_COLUMN);
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN)
        .setDedupConfig(dedupConfig).setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    // Should not throw an exception - TIMESTAMP is a valid type for dedupTimeColumn
    TableConfigUtils.validateDedupConfig(tableConfig, schema);
  }

  @Test
  public void testValidateInvalidDedupConfigs() {
    // Invalid STRING time column
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.STRING, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();

    Map<String, String> streamConfigs = getStreamConfigs();
    DedupConfig dedupConfig = new DedupConfig();
    dedupConfig.setMetadataTTL(10);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setDedupConfig(dedupConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setTimeColumnName(TIME_COLUMN)
        .setStreamConfigs(streamConfigs)
        .build();
    try {
      TableConfigUtils.validateDedupConfig(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "MetadataTTL must have time column: timeColumn in numeric type, found: STRING");
    }
  }

  @Test
  public void testRejectConsumptionDuringDownloadWhenUpsertMetadataReverts() {
    UpsertConfig partialUpsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    UpsertConfig allowDuringCommitConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    allowDuringCommitConfig.setAllowPartialUpsertConsumptionDuringCommit(true);
    UpsertConfig dropOutOfOrderConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    dropOutOfOrderConfig.setDropOutOfOrderRecord(true);
    UpsertConfig fullUpsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);

    ConsumingSegmentConsistencyModeListener consistencyModeListener =
        ConsumingSegmentConsistencyModeListener.getInstance();
    try {
      // Without PROTECTED mode nothing is reverted, so every policy is allowed
      consistencyModeListener.setMode(ConsumingSegmentConsistencyModeListener.Mode.RESTRICTED);
      checkConsumptionDuringUpsertRevert(partialUpsertConfig, ParallelSegmentConsumptionPolicy.ALLOW_ALWAYS, false);

      consistencyModeListener.setMode(ConsumingSegmentConsistencyModeListener.Mode.PROTECTED);
      checkConsumptionDuringUpsertRevert(partialUpsertConfig, ParallelSegmentConsumptionPolicy.ALLOW_ALWAYS, true);
      checkConsumptionDuringUpsertRevert(partialUpsertConfig,
          ParallelSegmentConsumptionPolicy.ALLOW_DURING_DOWNLOAD_ONLY, true);
      checkConsumptionDuringUpsertRevert(dropOutOfOrderConfig, ParallelSegmentConsumptionPolicy.ALLOW_ALWAYS, true);
      checkConsumptionDuringUpsertRevert(allowDuringCommitConfig, null, true);
      // A local build that fails or mismatches the committed CRC falls back to a download after releasing the semaphore
      checkConsumptionDuringUpsertRevert(partialUpsertConfig, ParallelSegmentConsumptionPolicy.ALLOW_DURING_BUILD_ONLY,
          true);
      checkConsumptionDuringUpsertRevert(partialUpsertConfig, ParallelSegmentConsumptionPolicy.DISALLOW_ALWAYS, false);
      checkConsumptionDuringUpsertRevert(partialUpsertConfig, null, false);
      // An explicit policy wins over the deprecated flag, and full upsert without out-of-order handling never reverts
      checkConsumptionDuringUpsertRevert(allowDuringCommitConfig, ParallelSegmentConsumptionPolicy.DISALLOW_ALWAYS,
          false);
      checkConsumptionDuringUpsertRevert(fullUpsertConfig, ParallelSegmentConsumptionPolicy.ALLOW_ALWAYS, false);
      // Pauseless tables consume during build by design, so they keep ALLOW_DURING_BUILD_ONLY but not download overlap
      TableConfigUtils.validateConsumptionDuringUpsertRevert(createTableConfigWithConsumptionPolicy(partialUpsertConfig,
          ParallelSegmentConsumptionPolicy.ALLOW_DURING_BUILD_ONLY, true));
      expectThrows(IllegalStateException.class, () -> TableConfigUtils.validateConsumptionDuringUpsertRevert(
          createTableConfigWithConsumptionPolicy(partialUpsertConfig, ParallelSegmentConsumptionPolicy.ALLOW_ALWAYS,
              true)));

      // The check is part of the upsert validation
      Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
          .addSingleValueDimension("myCol", DataType.STRING)
          .setPrimaryKeyColumns(List.of("myCol"))
          .build();
      TableConfig tableConfig =
          createTableConfigWithConsumptionPolicy(dropOutOfOrderConfig, ParallelSegmentConsumptionPolicy.ALLOW_ALWAYS);
      IllegalStateException e = expectThrows(IllegalStateException.class,
          () -> TableConfigUtils.validateUpsertConfig(tableConfig, schema));
      assertTrue(e.getMessage().endsWith("Set parallelSegmentConsumptionPolicy to DISALLOW_ALWAYS"), e.getMessage());
    } finally {
      consistencyModeListener.reset();
    }
  }

  @Test
  public void testValidatePauselessUpsertModes() {
    UpsertConfig fullUpsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    UpsertConfig partialUpsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    UpsertConfig dropOutOfOrderConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    dropOutOfOrderConfig.setDropOutOfOrderRecord(true);
    UpsertConfig outOfOrderColumnConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    outOfOrderColumnConfig.setOutOfOrderRecordColumn("isOutOfOrder");
    TableConfig pauselessFull = createTableConfigWithConsumptionPolicy(fullUpsertConfig, null, true);
    TableConfig pauselessPartial = createTableConfigWithConsumptionPolicy(partialUpsertConfig, null, true);
    TableConfig pauselessDropOutOfOrder = createTableConfigWithConsumptionPolicy(dropOutOfOrderConfig, null, true);
    TableConfig partial = createTableConfigWithConsumptionPolicy(partialUpsertConfig, null, false);
    TableConfig dropOutOfOrder = createTableConfigWithConsumptionPolicy(dropOutOfOrderConfig, null, false);
    TableConfig pauselessOutOfOrderColumn = createTableConfigWithConsumptionPolicy(outOfOrderColumnConfig, null, true);
    TableConfig outOfOrderColumn = createTableConfigWithConsumptionPolicy(outOfOrderColumnConfig, null, false);

    // A new pauseless table cannot use partial upsert or dropOutOfOrderRecord
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePauselessUpsertModes(pauselessPartial, null));
    assertTrue(e.getMessage().startsWith("Partial upsert cannot be used with pauseless consumption."),
        e.getMessage());
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePauselessUpsertModes(pauselessDropOutOfOrder, null));
    assertTrue(e.getMessage().startsWith(
        "dropOutOfOrderRecord and outOfOrderRecordColumn cannot be used with pauseless consumption."), e.getMessage());
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePauselessUpsertModes(pauselessOutOfOrderColumn, null));
    assertTrue(e.getMessage().startsWith(
        "dropOutOfOrderRecord and outOfOrderRecordColumn cannot be used with pauseless consumption."), e.getMessage());
    TableConfigUtils.validatePauselessUpsertModes(pauselessFull, null);
    TableConfigUtils.validatePauselessUpsertModes(partial, null);
    TableConfigUtils.validatePauselessUpsertModes(dropOutOfOrder, null);
    TableConfigUtils.validatePauselessUpsertModes(outOfOrderColumn, null);

    // An update is left to the backward compatibility check, so force=true can apply it
    TableConfigUtils.validatePauselessUpsertModes(pauselessPartial, partial);
    TableConfigUtils.validatePauselessUpsertModes(pauselessDropOutOfOrder, pauselessFull);

    // An update that turns either combination on is a violation, whether it enables pauseless, changes the upsert
    // mode or dropOutOfOrderRecord, or adds the upsert config
    TableConfig pauselessNoUpsert = createTableConfigWithConsumptionPolicy(null, null, true);
    assertPauselessUpsertViolation(pauselessPartial, partial, true);
    assertPauselessUpsertViolation(pauselessDropOutOfOrder, dropOutOfOrder, true);
    assertPauselessUpsertViolation(pauselessPartial, pauselessFull, true);
    assertPauselessUpsertViolation(pauselessDropOutOfOrder, pauselessFull, true);
    assertPauselessUpsertViolation(pauselessPartial, pauselessNoUpsert, true);
    assertPauselessUpsertViolation(pauselessOutOfOrderColumn, outOfOrderColumn, true);
    assertPauselessUpsertViolation(pauselessOutOfOrderColumn, pauselessFull, true);

    // An update of a table that already has a combination, or that does not turn one on, is not
    assertPauselessUpsertViolation(pauselessPartial, pauselessPartial, false);
    assertPauselessUpsertViolation(pauselessDropOutOfOrder, pauselessDropOutOfOrder, false);
    assertPauselessUpsertViolation(pauselessOutOfOrderColumn, pauselessOutOfOrderColumn, false);
    assertPauselessUpsertViolation(pauselessFull, pauselessFull, false);
    assertPauselessUpsertViolation(partial, pauselessPartial, false);

    // The check is part of the upsert validation
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateUpsertConfig(pauselessDropOutOfOrder, schema));
    assertTrue(e.getMessage().startsWith(
        "dropOutOfOrderRecord and outOfOrderRecordColumn cannot be used with pauseless consumption."), e.getMessage());
  }

  private static void assertPauselessUpsertViolation(TableConfig newConfig, TableConfig existingConfig,
      boolean expected) {
    List<String> violations = TableConfigUtils.validateBackwardCompatibility(newConfig, existingConfig);
    assertEquals(violations.stream()
        .anyMatch(v -> v.startsWith("pauseless consumption with partial upsert, dropOutOfOrderRecord")), expected,
        violations.toString());
  }

  @Test
  public void testConsumptionPolicyMatrix() {
    ConsumingSegmentConsistencyModeListener listener = ConsumingSegmentConsistencyModeListener.getInstance();
    try {
      for (boolean protectedMode : new boolean[]{false, true}) {
        listener.setMode(protectedMode ? ConsumingSegmentConsistencyModeListener.Mode.PROTECTED
            : ConsumingSegmentConsistencyModeListener.Mode.RESTRICTED);
        for (UpsertConfig.Mode mode : new UpsertConfig.Mode[]{UpsertConfig.Mode.FULL, UpsertConfig.Mode.PARTIAL}) {
          for (boolean drop : new boolean[]{false, true}) {
            UpsertConfig config = new UpsertConfig(mode);
            config.setDropOutOfOrderRecord(drop);
            for (ParallelSegmentConsumptionPolicy policy : ParallelSegmentConsumptionPolicy.values()) {
              boolean rejects = protectedMode && (mode == UpsertConfig.Mode.PARTIAL || drop)
                  && policy != ParallelSegmentConsumptionPolicy.DISALLOW_ALWAYS;
              checkConsumptionDuringUpsertRevert(config, policy, rejects);
            }
          }
        }
      }
    } finally {
      listener.reset();
    }
  }

  private void checkConsumptionDuringUpsertRevert(UpsertConfig upsertConfig, ParallelSegmentConsumptionPolicy policy,
      boolean expectRejected) {
    TableConfig tableConfig = createTableConfigWithConsumptionPolicy(upsertConfig, policy);
    if (expectRejected) {
      IllegalStateException e = expectThrows(IllegalStateException.class,
          () -> TableConfigUtils.validateConsumptionDuringUpsertRevert(tableConfig));
      assertTrue(e.getMessage().endsWith("Set parallelSegmentConsumptionPolicy to DISALLOW_ALWAYS"), e.getMessage());
      assertTrue(e.getMessage().startsWith(
          policy != null ? "parallelSegmentConsumptionPolicy " + policy : "allowPartialUpsertConsumptionDuringCommit"),
          e.getMessage());
    } else {
      TableConfigUtils.validateConsumptionDuringUpsertRevert(tableConfig);
    }
  }

  private TableConfig createTableConfigWithConsumptionPolicy(UpsertConfig upsertConfig,
      ParallelSegmentConsumptionPolicy policy) {
    return createTableConfigWithConsumptionPolicy(upsertConfig, policy, false);
  }

  private TableConfig createTableConfigWithConsumptionPolicy(UpsertConfig upsertConfig,
      ParallelSegmentConsumptionPolicy policy, boolean pauseless) {
    StreamIngestionConfig streamIngestionConfig = new StreamIngestionConfig(List.of(getStreamConfigs()));
    streamIngestionConfig.setParallelSegmentConsumptionPolicy(policy);
    streamIngestionConfig.setPauselessConsumptionEnabled(pauseless);
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setStreamIngestionConfig(streamIngestionConfig);
    return new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setIngestionConfig(ingestionConfig)
        .build();
  }

  @Test
  public void testValidateUpsertConfigWithMd5Disabled() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setHashFunction(HashFunction.MD5);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setStreamConfigs(getStreamConfigs())
        .build();
    try {
      PinotMd5Mode.setPinotMd5Disabled(true);
      IllegalStateException exception =
          expectThrows(IllegalStateException.class, () -> TableConfigUtils.validateUpsertConfig(tableConfig,
              schema));
      assertTrue(exception.getMessage().contains(CommonConstants.CONFIG_OF_PINOT_MD5_DISABLED));
    } finally {
      PinotMd5Mode.setPinotMd5Disabled(false);
    }
  }

  @Test
  public void testValidateDedupConfigWithMd5Disabled() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    DedupConfig dedupConfig = new DedupConfig();
    dedupConfig.setHashFunction(HashFunction.MD5);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setDedupConfig(dedupConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setStreamConfigs(getStreamConfigs())
        .build();
    try {
      PinotMd5Mode.setPinotMd5Disabled(true);
      IllegalStateException exception =
          expectThrows(IllegalStateException.class, () -> TableConfigUtils.validateDedupConfig(tableConfig,
              schema));
      assertTrue(exception.getMessage().contains(CommonConstants.CONFIG_OF_PINOT_MD5_DISABLED));
    } finally {
      PinotMd5Mode.setPinotMd5Disabled(false);
    }
  }

  @Test
  public void testValidateDedupConfigWithMd5DisabledAllowsUpsertModeNoneMd5() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    DedupConfig dedupConfig = new DedupConfig();
    dedupConfig.setHashFunction(HashFunction.NONE);
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.NONE);
    upsertConfig.setHashFunction(HashFunction.MD5);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(upsertConfig).setDedupConfig(dedupConfig).setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setStreamConfigs(getStreamConfigs())
        .build();
    try {
      PinotMd5Mode.setPinotMd5Disabled(true);
      TableConfigUtils.validate(tableConfig, schema);
    } finally {
      PinotMd5Mode.setPinotMd5Disabled(false);
    }
  }

  @Test
  public void testValidateUpsertConfig() {
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setComparisonColumn("myCol");
    SegmentPartitionConfig segmentPartitionConfig =
        new SegmentPartitionConfig(Map.of("myCol", new ColumnPartitionConfig("murmur", 4)));
    TableConfig validTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    Schema validSchema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    TableConfigUtils.validateUpsertConfig(validTableConfig, validSchema);

    // OFFLINE table without segment partition config should fail with partition config error
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "Offline upsert table must have segment partition config to ensure correct partition-based "
              + "segment assignment. Configure segmentPartitionConfig in the indexingConfig.");
    }

    // OFFLINE table with neither a comparison column nor a time column should fail, same as realtime upsert
    // (no implicit segment creation time fallback).
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "Offline upsert table must have a comparison column or a time column configured");
    }

    // OFFLINE table relying on the time column (no explicit comparison column) should be allowed, same as realtime.
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTimeColumnName("myCol")
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);

    // OFFLINE table with partial upsert should fail
    UpsertConfig partialUpsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setUpsertConfig(partialUpsertConfig)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Partial upsert is not supported for OFFLINE table");
    }

    validTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    TableConfigUtils.validateUpsertConfig(validTableConfig, validSchema);

    Schema schema =
        new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).addSingleValueDimension("myCol", DataType.STRING).build();
    try {
      TableConfigUtils.validateUpsertConfig(validTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Upsert/Dedup table must have primary key columns in the schema");
    }

    tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).setUpsertConfig(upsertConfig).build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "Upsert/Dedup table must use strict replica-group (i.e. strictReplicaGroup) based routing");
    }

    // invalid tag override with upsert
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setStreamConfigs(getStreamConfigs())
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setTagOverrideConfig(new TagOverrideConfig("T1_REALTIME", "T2_REALTIME"))
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);
      fail("Tag override must not be allowed with upsert");
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Invalid tenant tag override used for Upsert/Dedup table");
    }

    // tag override even with same tag for CONSUMING and COMPLETED with upsert should fail
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setStreamConfigs(getStreamConfigs())
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setTagOverrideConfig(new TagOverrideConfig("T1_REALTIME", "T1_REALTIME"))
        .build();

    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);
      fail("Tag override must not be allowed with upsert");
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Invalid tenant tag override used for Upsert/Dedup table");
    }

    // empty tag override with upsert should pass
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setStreamConfigs(getStreamConfigs())
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setTagOverrideConfig(new TagOverrideConfig(null, null))
        .build();
    TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);

    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);

    StarTreeIndexConfig starTreeIndexConfig = new StarTreeIndexConfig(List.of("myCol"), null,
        List.of(new AggregationFunctionColumnPair(AggregationFunctionType.COUNT, "myCol").toColumnName()), null, 10);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setStarTreeIndexConfigs(List.of(starTreeIndexConfig))
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "The upsert table cannot have star-tree index.");
    }

    // Metrics aggregation is incompatible with upsert; validated in validateMetricsAggregation via
    // validateIngestionConfig. With the aggregateMetrics flag:
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setAggregateMetrics(true)
        .build();
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Metrics aggregation and upsert cannot be enabled together");
    }

    // With aggregationConfigs in the Ingestion Config:
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setAggregationConfigs(List.of(new AggregationConfig("twiceSum", "SUM(twice)")));
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setIngestionConfig(ingestionConfig)
        .build();
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Metrics aggregation and upsert cannot be enabled together");
    }

    // With aggregationConfigs in the Ingestion Config and aggregateMetrics in the Indexing Config at the same time:
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setAggregateMetrics(true)
        .setIngestionConfig(ingestionConfig)
        .build();
    try {
      TableConfigUtils.validateIngestionConfig(tableConfig, validSchema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "Metrics aggregation cannot be enabled in the Indexing Config and Ingestion Config at the same time");
    }

    // Table upsert with delete column
    String stringTypeDelCol = "stringTypeDelCol";
    String delCol = "myDelCol";
    String mvCol = "mvCol";
    String timestampCol = "timestampCol";
    String invalidCol = "invalidCol";
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDeleteRecordColumn(stringTypeDelCol);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .setPrimaryKeyColumns(List.of("myPkCol"))
        .addSingleValueDimension("myCol", DataType.STRING)
        .addSingleValueDimension("myPkCol", DataType.STRING)
        .addSingleValueDimension(stringTypeDelCol, DataType.STRING)
        .addSingleValueDimension(delCol, DataType.BOOLEAN)
        .addSingleValueDimension(timestampCol, DataType.TIMESTAMP)
        .addMultiValueDimension(mvCol, DataType.STRING)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      fail("Shouldn't fail table creation when delete column type is single-valued.");
    }

    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDeleteRecordColumn(delCol);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      fail("Shouldn't fail table creation when delete column type is single-valued.");
    }

    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDeleteRecordColumn(timestampCol);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
      fail("Should have failed table creation when delete column type is timestamp.");
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "The deleteRecordColumn - timestampCol must be of type: String / Boolean / Numeric");
    }

    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDeleteRecordColumn(invalidCol);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
      fail("Should have failed table creation when invalid delete column entered.");
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Column invalidCol specified in deleteRecordColumn does not exist");
    }

    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDeleteRecordColumn(mvCol);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
      fail("Should have failed table creation when delete column type is multi-valued.");
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "The deleteRecordColumn - mvCol must be a single-valued column");
    }

    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDeleteRecordColumn(stringTypeDelCol);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .setPrimaryKeyColumns(List.of("myPkCol"))
        .addSingleValueDimension("myCol", DataType.STRING)
        .addMultiValueDimension("myPkCol", DataType.STRING)
        .addSingleValueDimension(stringTypeDelCol, DataType.STRING)
        .addSingleValueDimension(delCol, DataType.BOOLEAN)
        .addSingleValueDimension(timestampCol, DataType.TIMESTAMP)
        .addMultiValueDimension(mvCol, DataType.STRING)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
      fail("Should fail table creation when PK column type is multi-valued.");
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Upsert/Dedup primary key column: myPkCol cannot be of multi-value type");
    }

    // upsert deleted-keys-ttl configs with no deleted column
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDeletedKeysTTL(3600);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .setPrimaryKeyColumns(List.of("myPkCol"))
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .addSingleValueDimension("myCol", DataType.STRING)
        .addSingleValueDimension("myPkCol", DataType.STRING)
        .addSingleValueDimension(delCol, DataType.BOOLEAN)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Deleted Keys TTL can only be enabled with deleteRecordColumn set.");
    }

    // multiple comparison columns set for deleted-keys-ttl
    upsertConfig.setDeleteRecordColumn(delCol);
    upsertConfig.setComparisonColumns(List.of(TIME_COLUMN, "myCol"));
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .setPrimaryKeyColumns(List.of("myPkCol"))
        .addSingleValueDimension("myCol", DataType.STRING)
        .addSingleValueDimension("myPkCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .addSingleValueDimension(delCol, DataType.BOOLEAN)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "MetadataTTL / DeletedKeysTTL does not work with multiple comparison columns");
    }

    // comparison column with non-numeric type
    upsertConfig.setComparisonColumns(List.of("myCol"));
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "MetadataTTL / DeletedKeysTTL must have comparison column: myCol in numeric type, found: STRING");
    }

    // time column as comparison column
    upsertConfig.setComparisonColumns(List.of(TIME_COLUMN));
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    TableConfigUtils.validateUpsertConfig(tableConfig, schema);

    // upsert out-of-order configs
    String outOfOrderRecordColumn = "outOfOrderRecordColumn";
    boolean dropOutOfOrderRecord = true;
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDropOutOfOrderRecord(dropOutOfOrderRecord);
    upsertConfig.setOutOfOrderRecordColumn(outOfOrderRecordColumn);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .setPrimaryKeyColumns(List.of("myPkCol"))
        .addSingleValueDimension("myCol", DataType.STRING)
        .addSingleValueDimension("myPkCol", DataType.STRING)
        .addSingleValueDimension(outOfOrderRecordColumn, DataType.BOOLEAN)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "outOfOrderRecordColumn and dropOutOfOrderRecord shouldn't exist together for upsert table");
    }

    // outOfOrderRecordColumn not of type BOOLEAN
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setOutOfOrderRecordColumn(outOfOrderRecordColumn);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .setPrimaryKeyColumns(List.of("myPkCol"))
        .addSingleValueDimension("myCol", DataType.STRING)
        .addSingleValueDimension("myPkCol", DataType.STRING)
        .addSingleValueDimension(outOfOrderRecordColumn, DataType.STRING)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "The outOfOrderRecordColumn must be a single-valued BOOLEAN column");
    }

    // test dropOutOfOrderRecord cannot be enabled with SYNC consistency mode
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDropOutOfOrderRecord(true);
    upsertConfig.setConsistencyMode(UpsertConfig.ConsistencyMode.SYNC);
    upsertConfig.setNewSegmentTrackingTimeMs(60000L);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .setPrimaryKeyColumns(List.of("myPkCol"))
        .addSingleValueDimension("myCol", DataType.STRING)
        .addSingleValueDimension("myPkCol", DataType.STRING)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
      fail("Expected IllegalStateException for dropOutOfOrderRecord with SYNC consistency mode");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("dropOutOfOrderRecord cannot be enabled when consistencyMode is SYNC"));
    }

    // test dropOutOfOrderRecord cannot be enabled with SNAPSHOT consistency mode
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDropOutOfOrderRecord(true);
    upsertConfig.setConsistencyMode(UpsertConfig.ConsistencyMode.SNAPSHOT);
    upsertConfig.setNewSegmentTrackingTimeMs(60000L);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
      fail("Expected IllegalStateException for dropOutOfOrderRecord with SNAPSHOT consistency mode");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("dropOutOfOrderRecord cannot be enabled when consistencyMode is SNAPSHOT"));
    }

    // test dropOutOfOrderRecord is allowed with NONE consistency mode (should not throw)
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDropOutOfOrderRecord(true);
    upsertConfig.setConsistencyMode(UpsertConfig.ConsistencyMode.NONE);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    TableConfigUtils.validateUpsertConfig(tableConfig, schema);

    // test outOfOrderRecordColumn cannot be enabled with SYNC consistency mode
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setOutOfOrderRecordColumn("isOutOfOrder");
    upsertConfig.setConsistencyMode(UpsertConfig.ConsistencyMode.SYNC);
    upsertConfig.setNewSegmentTrackingTimeMs(60000L);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .setPrimaryKeyColumns(List.of("myPkCol"))
        .addSingleValueDimension("myCol", DataType.STRING)
        .addSingleValueDimension("myPkCol", DataType.STRING)
        .addSingleValueDimension("isOutOfOrder", DataType.BOOLEAN)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
      fail("Expected IllegalStateException for outOfOrderRecordColumn with SYNC consistency mode");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("outOfOrderRecordColumn cannot be configured when consistencyMode is SYNC"));
    }

    // test outOfOrderRecordColumn cannot be enabled with SNAPSHOT consistency mode
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setOutOfOrderRecordColumn("isOutOfOrder");
    upsertConfig.setConsistencyMode(UpsertConfig.ConsistencyMode.SNAPSHOT);
    upsertConfig.setNewSegmentTrackingTimeMs(60000L);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
      fail("Expected IllegalStateException for outOfOrderRecordColumn with SNAPSHOT consistency mode");
    } catch (IllegalStateException e) {
      assertTrue(
          e.getMessage().contains("outOfOrderRecordColumn cannot be configured when consistencyMode is SNAPSHOT"));
    }

    // test outOfOrderRecordColumn is allowed with NONE consistency mode (should not throw)
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setOutOfOrderRecordColumn("isOutOfOrder");
    upsertConfig.setConsistencyMode(UpsertConfig.ConsistencyMode.NONE);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    TableConfigUtils.validateUpsertConfig(tableConfig, schema);

    // test enableDeletedKeysCompactionConsistency shouldn't exist with metadataTTL
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setEnableDeletedKeysCompactionConsistency(true);
    upsertConfig.setMetadataTTL(1.0);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "enableDeletedKeysCompactionConsistency and metadataTTL shouldn't exist together for upsert table");
    }

    // test enableDeletedKeysCompactionConsistency shouldn't exist with enablePreload
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setEnableDeletedKeysCompactionConsistency(true);
    upsertConfig.setPreload(Enablement.ENABLE);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "enableDeletedKeysCompactionConsistency and preload shouldn't exist together for upsert table");
    }

    // test enableDeletedKeysCompactionConsistency should exist with deletedKeysTTL
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setEnableDeletedKeysCompactionConsistency(true);
    upsertConfig.setDeletedKeysTTL(0);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "enableDeletedKeysCompactionConsistency should exist with deletedKeysTTL for upsert table");
    }

    // test enableDeletedKeysCompactionConsistency should exist with enableSnapshot
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setEnableDeletedKeysCompactionConsistency(true);
    upsertConfig.setDeletedKeysTTL(100);
    upsertConfig.setSnapshot(Enablement.DISABLE);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(),
          "enableDeletedKeysCompactionConsistency should exist with snapshot for upsert table");
    }

    // test enableDeletedKeysCompactionConsistency should exist with UpsertCompactionTask / UpsertCompactMerge task
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setEnableDeletedKeysCompactionConsistency(true);
    upsertConfig.setDeletedKeysTTL(100);
    upsertConfig.setSnapshot(Enablement.ENABLE);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(upsertConfig)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(tableConfig, schema);
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "enableDeletedKeysCompactionConsistency should exist with UpsertCompactionTask "
          + "/ UpsertCompactMergeTask for upsert table");
    }
  }

  @Test
  public void testValidatePartialUpsertConfig() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol1", DataType.LONG)
        .addSingleValueDimension("myCol2", DataType.STRING)
        .addDateTime("myTimeCol", DataType.LONG, "1:DAYS:EPOCH", "1:DAYS")
        .setPrimaryKeyColumns(List.of("myCol1"))
        .build();

    Map<String, String> streamConfigs = getStreamConfigs();
    Map<String, UpsertConfig.Strategy> partialUpsertStratgies = new HashMap<>();
    partialUpsertStratgies.put("myCol2", UpsertConfig.Strategy.IGNORE);
    UpsertConfig partialUpsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    partialUpsertConfig.setPartialUpsertStrategies(partialUpsertStratgies);
    partialUpsertConfig.setDefaultPartialUpsertStrategy(UpsertConfig.Strategy.OVERWRITE);
    partialUpsertConfig.setComparisonColumn("myCol2");
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(partialUpsertConfig)
        .setNullHandlingEnabled(true)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setStreamConfigs(streamConfigs)
        .build();
    try {
      TableConfigUtils.validatePartialUpsertStrategies(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Merger cannot be applied to comparison column");
    }

    partialUpsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    partialUpsertConfig.setPartialUpsertStrategies(partialUpsertStratgies);
    partialUpsertConfig.setDefaultPartialUpsertStrategy(UpsertConfig.Strategy.OVERWRITE);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("myCol2")
        .setUpsertConfig(partialUpsertConfig)
        .setNullHandlingEnabled(true)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setStreamConfigs(streamConfigs)
        .build();
    try {
      TableConfigUtils.validatePartialUpsertStrategies(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Merger cannot be applied to time column");
    }

    partialUpsertStratgies.put("myCol1", UpsertConfig.Strategy.INCREMENT);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeCol")
        .setUpsertConfig(partialUpsertConfig)
        .setNullHandlingEnabled(true)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setStreamConfigs(streamConfigs)
        .build();
    try {
      TableConfigUtils.validatePartialUpsertStrategies(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Merger cannot be applied to primary key columns");
    }

    partialUpsertStratgies.clear();
    partialUpsertStratgies.put("randomCol", UpsertConfig.Strategy.OVERWRITE);
    try {
      TableConfigUtils.validatePartialUpsertStrategies(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Merger cannot be applied to non-existing column: randomCol");
    }

    partialUpsertStratgies.clear();
    partialUpsertStratgies.put("myCol2", UpsertConfig.Strategy.INCREMENT);
    try {
      TableConfigUtils.validatePartialUpsertStrategies(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "INCREMENT merger cannot be applied to non-numeric column: myCol2");
    }

    partialUpsertStratgies.clear();
    partialUpsertStratgies.put("myCol2", UpsertConfig.Strategy.APPEND);
    try {
      TableConfigUtils.validatePartialUpsertStrategies(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "APPEND merger cannot be applied to single-value column: myCol2");
    }

    partialUpsertStratgies.clear();
    partialUpsertStratgies.put("myTimeCol", UpsertConfig.Strategy.INCREMENT);
    try {
      TableConfigUtils.validatePartialUpsertStrategies(tableConfig, schema);
      fail();
    } catch (Exception e) {
      assertEquals(e.getMessage(), "INCREMENT merger cannot be applied to date time column: myTimeCol");
    }
  }

  /// Utility function that can be used to write simple tests that modify the table config and schema.
  ///
  /// This function has been designed to test the nullability of the partial upsert config, but feel free to use it to
  /// other tests as well (probably changing the method name).
  ///
  /// @param configureFun A BiConsumer that takes a TableConfigBuilder and a Schema.SchemaBuilder and modifies them
  ///                   accordingly to what the test needs.
  private void testPartialUpsertConfigNullability(BiConsumer<TableConfigBuilder, Schema.SchemaBuilder> configureFun) {
    Map<String, String> streamConfigs = getStreamConfigs();

    Map<String, UpsertConfig.Strategy> partialUpsertStratgies = new HashMap<>();
    partialUpsertStratgies.put("myTimeCol", UpsertConfig.Strategy.IGNORE);
    UpsertConfig partialUpsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    partialUpsertConfig.setPartialUpsertStrategies(partialUpsertStratgies);
    partialUpsertConfig.setDefaultPartialUpsertStrategy(UpsertConfig.Strategy.OVERWRITE);
    partialUpsertConfig.setComparisonColumn("myCol2");

    Schema.SchemaBuilder schemaBuilder = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol1", DataType.LONG)
        .addSingleValueDimension("myCol2", DataType.STRING)
        .addDateTime("myTimeCol", DataType.LONG, "1:DAYS:EPOCH", "1:DAYS")
        .setPrimaryKeyColumns(List.of("myCol1"));

    TableConfigBuilder tableConfigBuilder = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("timeCol")
        .setUpsertConfig(partialUpsertConfig)
        .setNullHandlingEnabled(true)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .setStreamConfigs(streamConfigs);

    configureFun.accept(tableConfigBuilder, schemaBuilder);

    TableConfig tableConfig = tableConfigBuilder.build();
    Schema schema = schemaBuilder.build();

    TableConfigUtils.validatePartialUpsertStrategies(tableConfig, schema);
  }

  /// Tests that the partial upsert config fails when the null handling is disabled.
  ///
  /// This means that both table config and schema nullability is turned off.
  @Test
  public void partialUpsertConfigFailWhenNotNullableColumns() {
    try {
      testPartialUpsertConfigNullability((tableConfigBuilder, schemaBuilder) -> {
        tableConfigBuilder.setNullHandlingEnabled(false);
        schemaBuilder.setEnableColumnBasedNullHandling(false);
      });
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Null handling must be enabled for partial upsert tables");
    }
  }

  /// Tests that the partial upsert config succeeds when table null handling is used.
  ///
  /// This means that schema nullability is turned off, but table null handling is turned on.
  @Test
  public void partialUpsertConfigSuccessWhenUsingTableLevelNullability() {
    testPartialUpsertConfigNullability((tableConfigBuilder, schemaBuilder) -> {
      tableConfigBuilder.setNullHandlingEnabled(true);
      schemaBuilder.setEnableColumnBasedNullHandling(false);
    });
  }

  /// Tests that the partial upsert config succeeds when column null handling is used.
  ///
  /// This means that schema nullability is turned on, but table null handling can be either true or false.
  @Test
  public void partialUpsertConfigSuccessWhenUsingColumnLevelNullability() {
    testPartialUpsertConfigNullability((tableConfigBuilder, schemaBuilder) -> {
      tableConfigBuilder.setNullHandlingEnabled(false);
      schemaBuilder.setEnableColumnBasedNullHandling(true);
    });

    testPartialUpsertConfigNullability((tableConfigBuilder, schemaBuilder) -> {
      tableConfigBuilder.setNullHandlingEnabled(true);
      schemaBuilder.setEnableColumnBasedNullHandling(true);
    });
  }

  @Test
  public void testValidateInstancePartitionsMap() {
    InstanceAssignmentConfig instanceAssignmentConfig = mock(InstanceAssignmentConfig.class);

    TableConfig tableConfigWithoutInstancePartitionsMap =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();

    // Call validate with a table-config without any instance partitions or instance assignment config
    TableConfigUtils.validateInstancePartitionsTypeMapConfig(tableConfigWithoutInstancePartitionsMap);

    TableConfig tableConfigWithInstancePartitionsMap =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
            .setInstancePartitionsMap(Map.of(InstancePartitionsType.OFFLINE, "test_OFFLINE"))
            .build();

    // Call validate with a table-config with instance partitions set but not instance assignment config
    TableConfigUtils.validateInstancePartitionsTypeMapConfig(tableConfigWithInstancePartitionsMap);

    TableConfig invalidTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInstancePartitionsMap(Map.of(InstancePartitionsType.OFFLINE, "test_OFFLINE"))
        .setInstanceAssignmentConfigMap(
            Map.of(InstancePartitionsType.OFFLINE.toString(), instanceAssignmentConfig))
        .build();
    try {
      // Call validate with instance partitions and config set for the same type
      TableConfigUtils.validateInstancePartitionsTypeMapConfig(invalidTableConfig);
      fail("Validation should have failed since both instancePartitionsMap and config are set");
    } catch (IllegalStateException ignored) {
    }
  }

  @Test
  public void testValidateHybridTableConfig() {
    TableConfig realtimeTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).build();
    TableConfig offlineTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    try {
      // Call validate hybrid table which realtime/offline tables are missing timeColumn.
      TableConfigUtils.verifyHybridTableConfigs(TABLE_NAME, offlineTableConfig, realtimeTableConfig);
      fail();
    } catch (IllegalStateException ignored) {
      // Expected
    }

    realtimeTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("secondsSinceEpoch")
        .build();
    offlineTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTimeColumnName("secondssinceepoch")
        .build();
    try {
      // Call validate hybrid table which realtime table and offline table have different time columns.
      TableConfigUtils.verifyHybridTableConfigs(TABLE_NAME, offlineTableConfig, realtimeTableConfig);
      fail();
    } catch (IllegalStateException ignored) {
      // Expected
    }

    realtimeTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName("secondsSinceEpoch")
        .setBrokerTenant("broker1")
        .build();
    offlineTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTimeColumnName("secondsSinceEpoch")
        .setBrokerTenant("broker2")
        .build();
    try {
      // Call validate hybrid table which realtime and offline table have different brokers.
      TableConfigUtils.verifyHybridTableConfigs(TABLE_NAME, offlineTableConfig, realtimeTableConfig);
      fail();
    } catch (IllegalArgumentException ignored) {
      // Expected
    }
  }

  @Test
  public void testValidateTTLConfigForUpsertConfig() {
    // Default comparison column (timestamp)
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setMetadataTTL(3600);
    upsertConfig.setSnapshot(Enablement.ENABLE);
    TableConfig tableConfigWithoutComparisonColumn = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(upsertConfig)
        .build();
    TableConfigUtils.validateTTLForUpsertConfig(tableConfigWithoutComparisonColumn, schema);

    // Invalid comparison columns: "myCol"
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setComparisonColumns(List.of("myCol"));
    upsertConfig.setSnapshot(Enablement.ENABLE);
    upsertConfig.setMetadataTTL(3600);
    TableConfig tableConfigWithInvalidComparisonColumn =
        new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
            .setTimeColumnName(TIME_COLUMN)
            .setUpsertConfig(upsertConfig)
            .build();
    try {
      TableConfigUtils.validateTTLForUpsertConfig(tableConfigWithInvalidComparisonColumn, schema);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }

    // Invalid comparison columns: multiple comparison columns are not supported for TTL-enabled upsert table.
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setComparisonColumns(List.of(TIME_COLUMN, "myCol"));
    upsertConfig.setSnapshot(Enablement.ENABLE);
    upsertConfig.setMetadataTTL(3600);
    TableConfig tableConfigWithInvalidComparisonColumn2 =
        new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
            .setTimeColumnName(TIME_COLUMN)
            .setUpsertConfig(upsertConfig)
            .build();
    try {
      TableConfigUtils.validateTTLForUpsertConfig(tableConfigWithInvalidComparisonColumn2, schema);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }

    // Invalid config with TTLConfig but Snapshot is not enabled
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setMetadataTTL(3600);
    upsertConfig.setSnapshot(Enablement.DISABLE);
    TableConfig tableConfigWithInvalidTTLConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(upsertConfig)
        .build();
    try {
      TableConfigUtils.validateTTLForUpsertConfig(tableConfigWithInvalidTTLConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }

    // Invalid STRING time column
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.STRING, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setMetadataTTL(3600);
    upsertConfig.setSnapshot(Enablement.ENABLE);
    tableConfigWithInvalidTTLConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(upsertConfig)
        .build();
    try {
      TableConfigUtils.validateTTLForUpsertConfig(tableConfigWithInvalidTTLConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      // Expected
    }

    // Valid TIMESTAMP time column
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("myCol"))
        .build();
    upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setMetadataTTL(3600);
    upsertConfig.setSnapshot(Enablement.ENABLE);
    TableConfig tableConfigWithValidTimestampTTLConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(upsertConfig)
        .build();
    // Should not throw an exception - TIMESTAMP is a valid type for time column with TTL
    TableConfigUtils.validateTTLForUpsertConfig(tableConfigWithValidTimestampTTLConfig, schema);
  }

  @SuppressWarnings("removal")
  private static InstanceAssignmentConfig createReplicaGroupInstanceAssignmentConfig(boolean replicaGroupBased,
      int numInstancesPerReplicaGroup, int numPartitions, int numInstancesPerPartition) {
    return new InstanceAssignmentConfig(new InstanceTagPoolConfig("DefaultTenant_OFFLINE", false, 0, null), null,
        new InstanceReplicaGroupPartitionConfig(replicaGroupBased, 0, 2, numInstancesPerReplicaGroup, numPartitions,
            numInstancesPerPartition, false, null), null, false);
  }

  private static TableConfigBuilder strictReplicaGroupTableConfigBuilder(TableType tableType) {
    return new TableConfigBuilder(tableType).setTableName(TABLE_NAME).setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG);
  }

  private static void assertStrictReplicaGroupRoutingFails(TableConfig tableConfig, String expectedMessage) {
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig));
    assertEquals(e.getMessage(), expectedMessage);
  }

  @SuppressWarnings("removal")
  @Test
  public void testValidateStrictReplicaGroupRouting() {
    String offlineKey = InstancePartitionsType.OFFLINE.name();
    SegmentPartitionConfig segmentPartitionConfig =
        new SegmentPartitionConfig(Map.of("myCol", new ColumnPartitionConfig("murmur", 4)));
    Map<String, InstanceAssignmentConfig> offlineInstanceAssignmentConfigMap =
        Map.of(offlineKey, createReplicaGroupInstanceAssignmentConfig(true, 0, 4, 1));
    SegmentAssignmentConfig replicaGroupSegmentAssignmentConfig =
        new SegmentAssignmentConfig(AssignmentStrategy.REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY, null);
    SegmentAssignmentConfig balancedSegmentAssignmentConfig =
        new SegmentAssignmentConfig(AssignmentStrategy.BALANCE_NUM_SEGMENT_ASSIGNMENT_STRATEGY, null);

    // Tables without strict replica-group routing are not validated
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setRoutingConfig(new RoutingConfig(null, null, RoutingConfig.REPLICA_GROUP_INSTANCE_SELECTOR_TYPE, false))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);

    // Dimension tables host every segment on every server
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setIsDimTable(true)
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);

    // OFFLINE table with partitioned replica-group instance assignment and one instance per partition
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setInstanceAssignmentConfigMap(offlineInstanceAssignmentConfigMap)
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);

    // OFFLINE table with the replica-group segment assignment strategy configured explicitly
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setInstanceAssignmentConfigMap(offlineInstanceAssignmentConfigMap)
        .setSegmentAssignmentConfigMap(Map.of(offlineKey, replicaGroupSegmentAssignmentConfig))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);

    // OFFLINE table with the round-robin replica-group strategy, which is the same as replica-group with one instance
    // per partition
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setInstanceAssignmentConfigMap(offlineInstanceAssignmentConfigMap)
        .setSegmentAssignmentConfigMap(Map.of(offlineKey,
            new SegmentAssignmentConfig(AssignmentStrategy.ROUND_ROBIN_REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY,
                null)))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);

    // Without numInstancesPerPartition, each partition gets numInstancesPerReplicaGroup instances, and the layout is
    // left to the controller when neither is set
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setInstanceAssignmentConfigMap(Map.of(offlineKey, createReplicaGroupInstanceAssignmentConfig(true, 1, 0, 0)))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setInstanceAssignmentConfigMap(Map.of(offlineKey, createReplicaGroupInstanceAssignmentConfig(true, 0, 0, 0)))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setInstanceAssignmentConfigMap(Map.of(offlineKey, createReplicaGroupInstanceAssignmentConfig(true, 2, 0, 0)))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing must have one instance per partition (numInstancesPerPartition, or "
            + "numInstancesPerReplicaGroup when it is not set) in OFFLINE instance assignment config to ensure all "
            + "segments of a partition are assigned to the same server");

    // OFFLINE table with a single partition keeps every segment on one instance per replica-group
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setInstanceAssignmentConfigMap(Map.of(offlineKey, createReplicaGroupInstanceAssignmentConfig(true, 0, 0, 1)))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);

    // OFFLINE table without OFFLINE instance assignment config
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing must have OFFLINE instance assignment config "
            + "(instanceAssignmentConfigMap) to ensure all segments of a partition are assigned to the same server");

    // OFFLINE table with the deprecated replicaGroupStrategyConfig, which takes effect only together with the
    // replica-group segment assignment strategy
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setReplicaGroupStrategyConfig(new ReplicaGroupStrategyConfig("myCol", 1))
        .setSegmentAssignmentConfigMap(Map.of(offlineKey, replicaGroupSegmentAssignmentConfig))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setReplicaGroupStrategyConfig(new ReplicaGroupStrategyConfig(null, 1))
        .setSegmentAssignmentConfigMap(Map.of(offlineKey, replicaGroupSegmentAssignmentConfig))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setReplicaGroupStrategyConfig(new ReplicaGroupStrategyConfig("myCol", 2))
        .setSegmentAssignmentConfigMap(Map.of(offlineKey, replicaGroupSegmentAssignmentConfig))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing must have one instance per partition (numInstancesPerPartition, or "
            + "numInstancesPerReplicaGroup when it is not set) in OFFLINE instance assignment config to ensure all "
            + "segments of a partition are assigned to the same server");
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setReplicaGroupStrategyConfig(new ReplicaGroupStrategyConfig("myCol", 1))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing must have OFFLINE instance assignment config "
            + "(instanceAssignmentConfigMap) to ensure all segments of a partition are assigned to the same server");

    // OFFLINE table with pre-configured instance partitions leaves the layout check to the controller, but still
    // cannot use a segment assignment strategy that ignores the partition
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setInstancePartitionsMap(Map.of(InstancePartitionsType.OFFLINE, "test_OFFLINE"))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setInstancePartitionsMap(Map.of(InstancePartitionsType.OFFLINE, "test_OFFLINE"))
        .setSegmentAssignmentConfigMap(Map.of(offlineKey, balancedSegmentAssignmentConfig))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing can only use 'replicagroup' or 'roundrobinreplicagroup' OFFLINE "
            + "segment assignment strategy, found: balanced");

    // OFFLINE table with non replica-group based instance assignment
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setInstanceAssignmentConfigMap(Map.of(offlineKey, createReplicaGroupInstanceAssignmentConfig(false, 0, 4, 1)))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing must use replica-group based OFFLINE instance assignment to ensure "
            + "all segments of a partition are assigned to the same server");

    // OFFLINE table with multiple instances per partition
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setInstanceAssignmentConfigMap(Map.of(offlineKey, createReplicaGroupInstanceAssignmentConfig(true, 0, 4, 2)))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing must have one instance per partition (numInstancesPerPartition, or "
            + "numInstancesPerReplicaGroup when it is not set) in OFFLINE instance assignment config to ensure all "
            + "segments of a partition are assigned to the same server");

    // OFFLINE table with a segment assignment strategy that ignores the partition
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.OFFLINE)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setInstanceAssignmentConfigMap(offlineInstanceAssignmentConfigMap)
        .setSegmentAssignmentConfigMap(Map.of(offlineKey, balancedSegmentAssignmentConfig))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing can only use 'replicagroup' or 'roundrobinreplicagroup' OFFLINE "
            + "segment assignment strategy, found: balanced");

    // REALTIME table without COMPLETED segment relocation places every partition on one instance per replica-group
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.CONSUMING.name(),
            createReplicaGroupInstanceAssignmentConfig(true, 0, 0, 0)))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);

    // REALTIME table with partitioned CONSUMING instance assignment needs one instance per partition
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.CONSUMING.name(),
            createReplicaGroupInstanceAssignmentConfig(true, 0, 4, 1)))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.CONSUMING.name(),
            createReplicaGroupInstanceAssignmentConfig(true, 1, 4, 0)))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.CONSUMING.name(),
            createReplicaGroupInstanceAssignmentConfig(true, 0, 4, 2)))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing must have one instance per partition (numInstancesPerPartition, or "
            + "numInstancesPerReplicaGroup when it is not set) in CONSUMING instance assignment config with multiple "
            + "partitions to ensure all segments of a partition are assigned to the same server");

    // REALTIME table with tag override that does not relocate COMPLETED segments
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .setTagOverrideConfig(new TagOverrideConfig(null, null))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .setTagOverrideConfig(new TagOverrideConfig("T1_REALTIME", "T1_REALTIME"))
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);

    // REALTIME table relocating COMPLETED segments through tag override, instance assignment config or pre-configured
    // instance partitions
    String relocationMessage =
        "Table using strict replica-group routing must not relocate COMPLETED segments (tagOverrideConfig with a "
            + "different realtimeCompleted tag, instanceAssignmentConfigMap.COMPLETED or "
            + "instancePartitionsMap.COMPLETED) to ensure all segments of a partition are assigned to the same server";
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .setTagOverrideConfig(new TagOverrideConfig("T1_REALTIME", "T2_REALTIME"))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig, relocationMessage);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.COMPLETED.name(),
            createReplicaGroupInstanceAssignmentConfig(true, 0, 4, 1)))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig, relocationMessage);
    tableConfig = strictReplicaGroupTableConfigBuilder(TableType.REALTIME)
        .setInstancePartitionsMap(Map.of(InstancePartitionsType.COMPLETED, "test_COMPLETED"))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig, relocationMessage);

    // Upsert and dedup tables are validated regardless of the instance selector
    RoutingConfig multiStageReplicaGroupRoutingConfig =
        new RoutingConfig(null, null, RoutingConfig.MULTI_STAGE_REPLICA_GROUP_SELECTOR_TYPE, false);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setRoutingConfig(multiStageReplicaGroupRoutingConfig)
        .setTagOverrideConfig(new TagOverrideConfig("T1_REALTIME", "T2_REALTIME"))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig, relocationMessage);
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setDedupConfig(new DedupConfig())
        .setRoutingConfig(multiStageReplicaGroupRoutingConfig)
        .setInstancePartitionsMap(Map.of(InstancePartitionsType.COMPLETED, "test_COMPLETED"))
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig, relocationMessage);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setRoutingConfig(multiStageReplicaGroupRoutingConfig)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .build();
    assertStrictReplicaGroupRoutingFails(tableConfig,
        "Table using strict replica-group routing must have OFFLINE instance assignment config "
            + "(instanceAssignmentConfigMap) to ensure all segments of a partition are assigned to the same server");
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setRoutingConfig(multiStageReplicaGroupRoutingConfig)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setInstanceAssignmentConfigMap(offlineInstanceAssignmentConfigMap)
        .build();
    TableConfigUtils.validateStrictReplicaGroupRouting(tableConfig);
  }

  @Test
  public void testValidatePartitionedReplicaGroupInstance() {
    String partitionColumn = "testPartitionCol";
    ReplicaGroupStrategyConfig replicaGroupStrategyConfig = new ReplicaGroupStrategyConfig(partitionColumn, 2);

    TableConfig tableConfigWithoutReplicaGroupStrategyConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    // Call validate with a table-config without replicaGroupStrategyConfig or replicaGroupPartitionConfig.
    TableConfigUtils.validatePartitionedReplicaGroupInstance(tableConfigWithoutReplicaGroupStrategyConfig);

    TableConfig tableConfigWithReplicaGroupStrategyConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    tableConfigWithReplicaGroupStrategyConfig.getValidationConfig()
        .setReplicaGroupStrategyConfig(replicaGroupStrategyConfig);

    // Call validate with a table-config with replicaGroupStrategyConfig and without replicaGroupPartitionConfig.
    TableConfigUtils.validatePartitionedReplicaGroupInstance(tableConfigWithReplicaGroupStrategyConfig);

    InstanceAssignmentConfig instanceAssignmentConfig = mock(InstanceAssignmentConfig.class);
    InstanceReplicaGroupPartitionConfig instanceReplicaGroupPartitionConfig =
        new InstanceReplicaGroupPartitionConfig(true, 0, 0, 0, 2, 0, false, partitionColumn);
    doReturn(instanceReplicaGroupPartitionConfig)
        .when(instanceAssignmentConfig)
        .getReplicaGroupPartitionConfig();

    TableConfig invalidTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInstanceAssignmentConfigMap(Map.of(TableType.OFFLINE.toString(), instanceAssignmentConfig))
        .build();
    invalidTableConfig.getValidationConfig().setReplicaGroupStrategyConfig(replicaGroupStrategyConfig);

    try {
      // Call validate with a table-config with replicaGroupStrategyConfig and replicaGroupPartitionConfig.
      TableConfigUtils.validatePartitionedReplicaGroupInstance(invalidTableConfig);
      fail("Validation should have failed since both replicaGroupStrategyConfig "
          + "and replicaGroupPartitionConfig are set");
    } catch (IllegalStateException ignored) {
    }
  }

  @Test
  public void testValidateImplicitRealtimeTablePartitionSelectorConfigs() {
    InstanceAssignmentConfig instanceAssignmentConfig = mock(InstanceAssignmentConfig.class);
    when(instanceAssignmentConfig.getPartitionSelector()).thenReturn(
        InstanceAssignmentConfig.PartitionSelector.IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR);

    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.CONSUMING.name(), instanceAssignmentConfig))
        .build();
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstanceAssignmentConfigs(tableConfig));
    assertTrue(
        e.getMessage().contains("IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR can only be used for REALTIME tables"));

    InstanceReplicaGroupPartitionConfig instanceReplicaGroupPartitionConfig =
        mock(InstanceReplicaGroupPartitionConfig.class);
    when(instanceReplicaGroupPartitionConfig.isReplicaGroupBased()).thenReturn(true);
    when(instanceAssignmentConfig.getReplicaGroupPartitionConfig()).thenReturn(instanceReplicaGroupPartitionConfig);
    TableConfig tableConfig2 = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.COMPLETED.name(), instanceAssignmentConfig))
        .build();
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstanceAssignmentConfigs(tableConfig2));
    assertTrue(e.getMessage()
        .contains(
            "IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR can only be used for CONSUMING instance partitions type"));

    when(instanceReplicaGroupPartitionConfig.isReplicaGroupBased()).thenReturn(false);
    when(instanceAssignmentConfig.getReplicaGroupPartitionConfig()).thenReturn(instanceReplicaGroupPartitionConfig);
    TableConfig tableConfig3 = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.CONSUMING.name(), instanceAssignmentConfig))
        .build();
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstanceAssignmentConfigs(tableConfig3));
    assertTrue(e.getMessage()
        .contains("IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR can only be used with replica group based instance "
            + "assignment"));

    when(instanceReplicaGroupPartitionConfig.isReplicaGroupBased()).thenReturn(true);
    when(instanceReplicaGroupPartitionConfig.getNumPartitions()).thenReturn(1);
    TableConfig tableConfig4 = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.CONSUMING.name(), instanceAssignmentConfig))
        .build();
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstanceAssignmentConfigs(tableConfig4));
    assertTrue(e.getMessage()
        .contains("numPartitions should not be explicitly set when using IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR"));

    when(instanceReplicaGroupPartitionConfig.isReplicaGroupBased()).thenReturn(true);
    when(instanceReplicaGroupPartitionConfig.getNumPartitions()).thenReturn(0);
    when(instanceReplicaGroupPartitionConfig.getNumInstancesPerPartition()).thenReturn(2);
    TableConfig tableConfig5 = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.CONSUMING.name(), instanceAssignmentConfig))
        .build();
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstanceAssignmentConfigs(tableConfig5));
    assertTrue(e.getMessage()
        .contains("numInstancesPerPartition must be 1 when using IMPLICIT_REALTIME_TABLE_PARTITION_SELECTOR"));

    when(instanceReplicaGroupPartitionConfig.getNumPartitions()).thenReturn(0);
    when(instanceReplicaGroupPartitionConfig.getNumInstancesPerPartition()).thenReturn(0);
    TableConfig tableConfig6 = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.CONSUMING.name(), instanceAssignmentConfig))
        .build();
    TableConfigUtils.validateInstanceAssignmentConfigs(tableConfig6);
  }

  private Map<String, String> getStreamConfigs() {
    Map<String, String> streamConfigs = new HashMap<>();
    streamConfigs.put("streamType", "kafka");
    streamConfigs.put("stream.kafka.topic.name", "test");
    streamConfigs.put("stream.kafka.decoder.class.name",
        "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder");
    return streamConfigs;
  }

  private Map<String, String> getKafkaStreamConfigs() {
    Map<String, String> streamConfigs = new HashMap<>();
    streamConfigs.put("streamType", "kafka");
    streamConfigs.put("stream.kafka.topic.name", "test");
    streamConfigs.put("stream.kafka.decoder.class.name",
        "org.apache.pinot.plugin.inputformat.protobuf.ProtoBufMessageDecoder");
    streamConfigs.put("stream.kafka.decoder.prop.descriptorFile", "file://test");
    streamConfigs.put("stream.kafka.decoder.prop.protoClassName", "test");
    return streamConfigs;
  }

  private Map<String, String> getPulsarStreamConfigs() {
    Map<String, String> streamConfigs = new HashMap<>();
    streamConfigs.put("streamType", "pulsar");
    streamConfigs.put("stream.pulsar.topic.name", "test");
    streamConfigs.put("stream.pulsar.decoder.prop.descriptorFile", "file://test");
    streamConfigs.put("stream.pulsar.decoder.prop.protoClassName", "test");
    streamConfigs.put("stream.pulsar.decoder.class.name",
        "org.apache.pinot.plugin.inputformat.protobuf.ProtoBufMessageDecoder");
    return streamConfigs;
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForValidOfflineTable() {
    InstanceAssignmentConfig config =
        new InstanceAssignmentConfig(new InstanceTagPoolConfig("DefaultTenant", true, 0, null), null,
            new InstanceReplicaGroupPartitionConfig(true, 0, 0, 0, 0, 0, false, null), null, false);

    TableConfig tableConfig =
        new TableConfig("table", TableType.OFFLINE.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, Map.of("OFFLINE", config), null, null, null, null, null, null, false, null, null,
            null, null);

    // Should not throw
    TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig);
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForValidRealtimeTable() {
    InstanceAssignmentConfig config =
        new InstanceAssignmentConfig(new InstanceTagPoolConfig("DefaultTenant", true, 0, null), null,
            new InstanceReplicaGroupPartitionConfig(true, 0, 0, 0, 0, 0, false, null), null, false);

    TableConfig tableConfig =
        new TableConfig("table", TableType.REALTIME.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, Map.of("CONSUMING", config), null, null, null, null, null, null, false, null, null,
            null, null);

    // Should not throw
    TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig);
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForNoIACOfflineTable() {
    TableConfig tableConfig =
        new TableConfig("table", TableType.OFFLINE.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, null, null, null, null, null, null, null, false, null, null, null, null);

    assertThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig));
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForNoIACRealtimeTable() {
    TableConfig tableConfig =
        new TableConfig("table", TableType.REALTIME.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, null, null, null, null, null, null, null, false, null, null, null, null);

    assertThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig));
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForNoPoolsOfflineTable() {
    InstanceAssignmentConfig config =
        new InstanceAssignmentConfig(new InstanceTagPoolConfig("DefaultTenant", false, 0, null), null,
            new InstanceReplicaGroupPartitionConfig(true, 0, 0, 0, 0, 0, false, null), null, false);

    TableConfig tableConfig =
        new TableConfig("table", TableType.OFFLINE.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, Map.of("OFFLINE", config), null, null, null, null, null, null, false, null, null,
            null, null);

    assertThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig));
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForNoPoolsRealtimeTable() {
    InstanceAssignmentConfig config =
        new InstanceAssignmentConfig(new InstanceTagPoolConfig("DefaultTenant", false, 0, null), null,
            new InstanceReplicaGroupPartitionConfig(true, 0, 0, 0, 0, 0, false, null), null, false);

    TableConfig tableConfig =
        new TableConfig("table", TableType.REALTIME.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, Map.of("CONSUMING", config), null, null, null, null, null, null, false, null, null,
            null, null);

    assertThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig));
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForNoRgOfflineTable() {
    InstanceAssignmentConfig config =
        new InstanceAssignmentConfig(new InstanceTagPoolConfig("DefaultTenant", true, 0, null), null,
            new InstanceReplicaGroupPartitionConfig(false, 0, 0, 0, 0, 0, false, null), null, false);

    TableConfig tableConfig =
        new TableConfig("table", TableType.OFFLINE.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, Map.of("OFFLINE", config), null, null, null, null, null, null, false, null, null,
            null, null);

    assertThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig));
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForNoRGRealtimeTable() {
    InstanceAssignmentConfig config =
        new InstanceAssignmentConfig(new InstanceTagPoolConfig("DefaultTenant", true, 0, null), null,
            new InstanceReplicaGroupPartitionConfig(false, 0, 0, 0, 0, 0, false, null), null, false);

    TableConfig tableConfig =
        new TableConfig("table", TableType.REALTIME.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, Map.of("CONSUMING", config), null, null, null, null, null, null, false, null, null,
            null, null);

    assertThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig));
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForDimensionTable() {
    TableConfig tableConfig =
        new TableConfig("table", TableType.OFFLINE.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, null, null, null, null, null, null, null, true, null, null, null, null);

    // Should not throw
    TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig);
  }

  @Test
  public void testValidateInstancePoolsAndReplicaGroupsForColocatedTable() {
    Map<InstancePartitionsType, String> instancePartitionsMap =
        Map.of(InstancePartitionsType.CONSUMING, "referenceTable_CONSUMING");
    TableConfig tableConfig =
        new TableConfig("table", TableType.OFFLINE.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig("DefaultTenant", "DefaultTenant", null), new IndexingConfig(), new TableCustomConfig(null),
            null, null, null, null, null, null, null, null, null, null, null, true, null, instancePartitionsMap, null,
            null);

    // Should not throw
    TableConfigUtils.validateInstancePoolsAndReplicaGroups(tableConfig);
  }

  @SuppressWarnings("deprecation")
  @Test
  public void testConvertFromLegacyTableConfig() {
    String expectedPushFrequency = "HOURLY";
    String expectedPushType = "APPEND";

    Map<String, String> expectedStreamConfigsMap = getTestStreamConfigs();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setSegmentPushFrequency(expectedPushFrequency)
        .setSegmentPushType(expectedPushType)
        .setStreamConfigs(expectedStreamConfigsMap)
        .build();

    // Before conversion, the ingestion config should be null.
    assertNull(tableConfig.getIngestionConfig());

    // Perform conversion.
    TableConfigUtils.convertFromLegacyTableConfig(tableConfig);

    // After conversion, assert that the configs are transferred ingestionConfig.
    IngestionConfig ingestionConfig = tableConfig.getIngestionConfig();
    assertNotNull(ingestionConfig);
    BatchIngestionConfig batchIngestionConfig = ingestionConfig.getBatchIngestionConfig();
    assertNotNull(batchIngestionConfig);
    assertEquals(batchIngestionConfig.getSegmentIngestionFrequency(), expectedPushFrequency);
    assertEquals(batchIngestionConfig.getSegmentIngestionType(), expectedPushType);

    StreamIngestionConfig streamIngestionConfig = ingestionConfig.getStreamIngestionConfig();
    assertNotNull(streamIngestionConfig);
    Map<String, String> actualStreamConfigsMap = streamIngestionConfig.getStreamConfigMaps().get(0);
    assertEquals(actualStreamConfigsMap, expectedStreamConfigsMap);

    // Assert that the deprecated fields are cleared.
    assertNull(tableConfig.getIndexingConfig().getStreamConfigs());

    SegmentsValidationAndRetentionConfig validationConfig = tableConfig.getValidationConfig();
    assertNull(validationConfig.getSegmentPushFrequency());
    assertNull(validationConfig.getSegmentPushType());
  }

  private Map<String, String> getTestStreamConfigs() {
    String streamType = "testStream";
    String topic = "testTopic";
    String consumerFactoryClass = TestStreamConsumerFactory.class.getName();
    String decoderClass = TestStreamMessageDecoder.class.getName();

    // All mandatory properties set
    Map<String, String> streamConfigMap = new HashMap<>();
    streamConfigMap.put(StreamConfigProperties.STREAM_TYPE, "streamType");
    streamConfigMap.put(
        StreamConfigProperties.constructStreamProperty(streamType, StreamConfigProperties.STREAM_TOPIC_NAME), topic);
    streamConfigMap.put(StreamConfigProperties.constructStreamProperty(streamType,
        StreamConfigProperties.STREAM_CONSUMER_FACTORY_CLASS), consumerFactoryClass);
    streamConfigMap.put(
        StreamConfigProperties.constructStreamProperty(streamType, StreamConfigProperties.STREAM_DECODER_CLASS),
        decoderClass);

    return streamConfigMap;
  }

  private static class TestStreamMessageDecoder implements StreamMessageDecoder<byte[]> {

    @Override
    public void init(Map<String, String> props, Set<String> fieldsToRead, String topicName) {
    }

    @Nullable
    @Override
    public GenericRow decode(byte[] payload, GenericRow destination) {
      return null;
    }

    @Nullable
    @Override
    public GenericRow decode(byte[] payload, int offset, int length, GenericRow destination) {
      return null;
    }
  }

  private static class TestStreamConsumerFactory extends StreamConsumerFactory {

    @Override
    public StreamMetadataProvider createPartitionMetadataProvider(String clientId, int partition) {
      return null;
    }

    @Override
    public StreamMetadataProvider createStreamMetadataProvider(String clientId) {
      return null;
    }

    @Override
    public PartitionGroupConsumer createPartitionGroupConsumer(String clientId,
        PartitionGroupConsumptionStatus partitionGroupConsumptionStatus) {
      return null;
    }
  }

  @Test
  public void testOverwriteTableConfigForTier()
      throws Exception {
    String col1CfgStr = "{"
        + "  \"name\": \"col1\","
        + "  \"encodingType\": \"DICTIONARY\","
        + "  \"indexes\": {"
        + "    \"bloom\": {\"enabled\": \"true\"}"
        + "  },"
        + "  \"tierOverwrites\": {"
        + "    \"coldTier\": {"
        + "      \"encodingType\": \"RAW\","
        + "      \"indexes\": {}"
        + "    }"
        + "  }"
        + "}";
    FieldConfig col2Cfg = JsonUtils.stringToObject(col1CfgStr, FieldConfig.class);
    String stIdxCfgStr = "{"
        + "  \"dimensionsSplitOrder\": [\"col1\"],"
        + "  \"functionColumnPairs\": [\"MAX__col1\"],"
        + "  \"maxLeafRecords\": 10"
        + "}";
    StarTreeIndexConfig stIdxCfg = JsonUtils.stringToObject(stIdxCfgStr, StarTreeIndexConfig.class);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setStarTreeIndexConfigs(List.of(stIdxCfg))
        .setTierOverwrites(JsonUtils.stringToJsonNode("{\"coldTier\": {\"starTreeIndexConfigs\": []}}"))
        .setFieldConfigList(List.of(col2Cfg))
        .build();

    TableConfig tierTblCfg = TableConfigUtils.overwriteTableConfigForTier(tableConfig, "unknownTier");
    assertEquals(tierTblCfg, tableConfig);
    tierTblCfg = TableConfigUtils.overwriteTableConfigForTier(tableConfig, null);
    assertEquals(tierTblCfg, tableConfig);
    // Check original TableConfig and tier specific TableConfig
    assertEquals(tierTblCfg.getFieldConfigList().get(0).getEncodingType(), FieldConfig.EncodingType.DICTIONARY);
    assertEquals(tierTblCfg.getFieldConfigList().get(0).getIndexes().size(), 1);
    assertEquals(tierTblCfg.getIndexingConfig().getStarTreeIndexConfigs().size(), 1);
    tierTblCfg = TableConfigUtils.overwriteTableConfigForTier(tableConfig, "coldTier");
    assertEquals(tierTblCfg.getFieldConfigList().get(0).getEncodingType(), FieldConfig.EncodingType.RAW);
    assertEquals(tierTblCfg.getFieldConfigList().get(0).getIndexes().size(), 0);
    assertEquals(tierTblCfg.getIndexingConfig().getStarTreeIndexConfigs().size(), 0);
  }

  @Test
  public void testOverwriteTableConfigForTierWithError()
      throws Exception {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTierOverwrites(JsonUtils.stringToJsonNode("{\"coldTier\": {\"starTreeIndexConfigs\": {}}}"))
        .build();
    TableConfig tierTblCfg = TableConfigUtils.overwriteTableConfigForTier(tableConfig, "coldTier");
    assertEquals(tierTblCfg, tableConfig);
  }

  @Test
  public void testOverwriteTableConfigForTierFastPathReturnsSameInstance() {
    FieldConfig col1 = new FieldConfig.Builder("col1")
        .withIndexes(indexesWithForwardEncoding(FieldConfig.EncodingType.DICTIONARY))
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setFieldConfigList(List.of(col1))
        .build();
    assertSame(TableConfigUtils.overwriteTableConfigForTier(tableConfig, "coldTier"), tableConfig);
  }

  @Test
  public void testGetPartitionColumnWithoutAnyConfig() {
    // without instanceAssignmentConfigMap
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).build();
    assertNull(TableConfigUtils.getPartitionColumn(tableConfig));
  }

  @SuppressWarnings("removal")
  @Test
  public void testValidateAcceptsReplicaGroupStrategyConfig()
      throws IOException {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    tableConfig.getValidationConfig().setReplicaGroupStrategyConfig(new ReplicaGroupStrategyConfig("myCol", 1));
    // The deprecated config must still be parsed and accepted
    TableConfigUtils.validate(JsonUtils.stringToObject(tableConfig.toJsonString(), TableConfig.class), schema);
  }

  @Test
  public void testValidateSegmentAssignmentConfigs() {
    String offlineKey = InstancePartitionsType.OFFLINE.name();
    SegmentPartitionConfig segmentPartitionConfig =
        new SegmentPartitionConfig(Map.of("myCol", new ColumnPartitionConfig("murmur", 4)));

    // Both the strategy and the partition column are optional, and the strategy is case insensitive
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setSegmentAssignmentConfigMap(Map.of(offlineKey, new SegmentAssignmentConfig(null, null)))
        .build();
    TableConfigUtils.validateSegmentAssignmentConfigs(tableConfig);
    tableConfig.setSegmentAssignmentConfigMap(Map.of(offlineKey, new SegmentAssignmentConfig(null, "myCol")));
    TableConfigUtils.validateSegmentAssignmentConfigs(tableConfig);
    tableConfig.setSegmentAssignmentConfigMap(Map.of(offlineKey,
        new SegmentAssignmentConfig(AssignmentStrategy.ROUND_ROBIN_REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY,
            "myCol")));
    TableConfigUtils.validateSegmentAssignmentConfigs(tableConfig);
    tableConfig.setSegmentAssignmentConfigMap(Map.of(offlineKey, new SegmentAssignmentConfig("ReplicaGroup", "myCol")));
    TableConfigUtils.validateSegmentAssignmentConfigs(tableConfig);
    tableConfig.setSegmentAssignmentConfigMap(Map.of(offlineKey,
        new SegmentAssignmentConfig(AssignmentStrategy.ROUND_ROBIN_SEGMENT_ASSIGNMENT_STRATEGY, null)));
    TableConfigUtils.validateSegmentAssignmentConfigs(tableConfig);

    // The strategy must be a known one
    tableConfig.setSegmentAssignmentConfigMap(Map.of(offlineKey, new SegmentAssignmentConfig("unknown", null)));
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateSegmentAssignmentConfigs(tableConfig));
    assertEquals(e.getMessage(),
        "Invalid segment assignment strategy: unknown for: OFFLINE of table: testTable_OFFLINE");

    // The partition column only applies to partition based strategies
    tableConfig.setSegmentAssignmentConfigMap(Map.of(offlineKey,
        new SegmentAssignmentConfig(AssignmentStrategy.BALANCE_NUM_SEGMENT_ASSIGNMENT_STRATEGY, "myCol")));
    e = expectThrows(IllegalStateException.class, () -> TableConfigUtils.validateSegmentAssignmentConfigs(tableConfig));
    assertEquals(e.getMessage(), "Partition column: myCol does not apply to the segment assignment strategy for: "
        + "OFFLINE of table: testTable_OFFLINE");
    TableConfig dimTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIsDimTable(true)
        .setSegmentPartitionConfig(segmentPartitionConfig)
        .setSegmentAssignmentConfigMap(Map.of(offlineKey, new SegmentAssignmentConfig(null, "myCol")))
        .build();
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateSegmentAssignmentConfigs(dimTableConfig));
    assertEquals(e.getMessage(), "Partition column: myCol does not apply to the segment assignment strategy for: "
        + "OFFLINE of table: testTable_OFFLINE");

    // The partition column must be a column of the segment partition config
    tableConfig.setSegmentAssignmentConfigMap(Map.of(offlineKey, new SegmentAssignmentConfig(null, "otherCol")));
    e = expectThrows(IllegalStateException.class, () -> TableConfigUtils.validateSegmentAssignmentConfigs(tableConfig));
    assertEquals(e.getMessage(),
        "Partition column: otherCol configured for segment assignment is not found in segment partition config");
  }

  private static InstanceAssignmentConfig createInstanceAssignmentConfig(@Nullable String partitionColumn) {
    return new InstanceAssignmentConfig(new InstanceTagPoolConfig("DefaultTenant_OFFLINE", false, 0, null), null,
        new InstanceReplicaGroupPartitionConfig(true, 0, 2, 0, 4, 1, false, partitionColumn), null, false);
  }

  @Test
  public void testValidatePartitionedSegmentAssignment() {
    String offlineKey = InstancePartitionsType.OFFLINE.name();
    SegmentPartitionConfig singleColumnPartitionConfig =
        new SegmentPartitionConfig(Map.of("myCol", new ColumnPartitionConfig("murmur", 4)));
    SegmentPartitionConfig multiColumnPartitionConfig = new SegmentPartitionConfig(Map.of(
        "myCol", new ColumnPartitionConfig("murmur", 4),
        "otherCol", new ColumnPartitionConfig("murmur", 4)
    ));

    // Without configured partition column, the segment partition config must have exactly one column
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
    TableConfig noPartitionConfig = tableConfig;
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePartitionedSegmentAssignment(noPartitionConfig, offlineKey));
    assertEquals(e.getMessage(), "Offline table with partitioned instance partitions must have segment partition "
        + "config (segmentPartitionConfig in the indexingConfig) to resolve the partition of a segment");
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(singleColumnPartitionConfig)
        .build();
    TableConfigUtils.validatePartitionedSegmentAssignment(tableConfig, offlineKey);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(multiColumnPartitionConfig)
        .build();
    TableConfig multiColumnConfig = tableConfig;
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePartitionedSegmentAssignment(multiColumnConfig, offlineKey));
    assertEquals(e.getMessage(), "Offline table with partitioned instance partitions must configure the partition "
        + "column (partitionColumn in the segment assignment config) when segment partition config has multiple "
        + "columns");

    // The configured partition column must be a column of the segment partition config
    Map<String, SegmentAssignmentConfig> segmentAssignmentConfigMap =
        Map.of(offlineKey, new SegmentAssignmentConfig(null, "myCol"));
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(multiColumnPartitionConfig)
        .setSegmentAssignmentConfigMap(segmentAssignmentConfigMap)
        .build();
    TableConfigUtils.validatePartitionedSegmentAssignment(tableConfig, offlineKey);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(
            new SegmentPartitionConfig(Map.of("otherCol", new ColumnPartitionConfig("murmur", 4))))
        .setSegmentAssignmentConfigMap(segmentAssignmentConfigMap)
        .build();
    TableConfig missingColumnConfig = tableConfig;
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePartitionedSegmentAssignment(missingColumnConfig, offlineKey));
    assertEquals(e.getMessage(),
        "Partition column: myCol configured for segment assignment is not found in segment partition config");

    // The deprecated partition column of the instance assignment config is still honored
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(multiColumnPartitionConfig)
        .setInstanceAssignmentConfigMap(Map.of(offlineKey, createInstanceAssignmentConfig("myCol")))
        .build();
    TableConfigUtils.validatePartitionedSegmentAssignment(tableConfig, offlineKey);

    // The segment assignment strategy configured for the key, if any, must be partition based
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(singleColumnPartitionConfig)
        .setSegmentAssignmentConfigMap(Map.of(offlineKey,
            new SegmentAssignmentConfig(AssignmentStrategy.ROUND_ROBIN_REPLICA_GROUP_SEGMENT_ASSIGNMENT_STRATEGY,
                null)))
        .build();
    TableConfigUtils.validatePartitionedSegmentAssignment(tableConfig, offlineKey);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(singleColumnPartitionConfig)
        .setSegmentAssignmentConfigMap(Map.of(offlineKey,
            new SegmentAssignmentConfig(AssignmentStrategy.BALANCE_NUM_SEGMENT_ASSIGNMENT_STRATEGY, null)))
        .build();
    TableConfig balancedConfig = tableConfig;
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePartitionedSegmentAssignment(balancedConfig, offlineKey));
    assertEquals(e.getMessage(), "Segment assignment strategy: balanced for: OFFLINE of table: testTable_OFFLINE must "
        + "be partition based because the instance partitions are partitioned");

    // Dimension tables are assigned to all servers regardless of the instance partitions
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setIsDimTable(true)
        .setSegmentAssignmentConfigMap(Map.of(offlineKey,
            new SegmentAssignmentConfig(AssignmentStrategy.DIM_TABLE_SEGMENT_ASSIGNMENT_STRATEGY, null)))
        .build();
    TableConfigUtils.validatePartitionedSegmentAssignment(tableConfig, offlineKey);

    // Partitioned OFFLINE instance assignment config runs the validation
    InstanceAssignmentConfig instanceAssignmentConfig = createInstanceAssignmentConfig(null);
    Map<String, InstanceAssignmentConfig> instanceAssignmentConfigMap = Map.of(offlineKey, instanceAssignmentConfig);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInstanceAssignmentConfigMap(instanceAssignmentConfigMap)
        .build();
    TableConfig partitionedConfig = tableConfig;
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstanceAssignmentConfigs(partitionedConfig));
    assertEquals(e.getMessage(), "Offline table with partitioned instance partitions must have segment partition "
        + "config (segmentPartitionConfig in the indexingConfig) to resolve the partition of a segment");
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentPartitionConfig(singleColumnPartitionConfig)
        .setInstanceAssignmentConfigMap(instanceAssignmentConfigMap)
        .build();
    TableConfigUtils.validateInstanceAssignmentConfigs(tableConfig);

    // Partitioned instance assignment config of a tier of an OFFLINE table runs the validation too
    List<TierConfig> tierConfigs = List.of(new TierConfig("hotTier", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "30d",
        null, TierFactory.PINOT_SERVER_STORAGE_TYPE, "hotTier_OFFLINE", null, null));
    Map<String, InstanceAssignmentConfig> tierInstanceAssignmentConfigMap = Map.of("hotTier", instanceAssignmentConfig);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTierConfigList(tierConfigs)
        .setInstanceAssignmentConfigMap(tierInstanceAssignmentConfigMap)
        .build();
    TableConfig tierConfigWithoutPartitionConfig = tableConfig;
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateInstanceAssignmentConfigs(tierConfigWithoutPartitionConfig));
    assertEquals(e.getMessage(), "Offline table with partitioned instance partitions must have segment partition "
        + "config (segmentPartitionConfig in the indexingConfig) to resolve the partition of a segment");
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTierConfigList(tierConfigs)
        .setSegmentPartitionConfig(singleColumnPartitionConfig)
        .setInstanceAssignmentConfigMap(tierInstanceAssignmentConfigMap)
        .build();
    TableConfigUtils.validateInstanceAssignmentConfigs(tableConfig);

    // Instance assignment configs of a REALTIME table are not validated because the partition of a realtime segment
    // is encoded in its name
    tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.COMPLETED.name(), instanceAssignmentConfig))
        .build();
    TableConfigUtils.validateInstanceAssignmentConfigs(tableConfig);
  }

  @SuppressWarnings("removal")
  @Test
  public void testValidatePartitionColumnConsistency() {
    String offlineKey = InstancePartitionsType.OFFLINE.name();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentAssignmentConfigMap(Map.of(
            offlineKey, new SegmentAssignmentConfig(null, "myCol"),
            "hotTier", new SegmentAssignmentConfig(null, "myCol")
        ))
        .setInstanceAssignmentConfigMap(Map.of(offlineKey, createInstanceAssignmentConfig("myCol")))
        .build();
    TableConfigUtils.validatePartitionColumnConsistency(tableConfig);

    // A different column is rejected wherever it is configured
    String expectedMessage = "Table: testTable_OFFLINE must configure the same partition column in "
        + "segmentAssignmentConfigMap, instanceAssignmentConfigMap and replicaGroupStrategyConfig, found: [myCol, "
        + "otherCol]";
    tableConfig.setSegmentAssignmentConfigMap(Map.of(
        offlineKey, new SegmentAssignmentConfig(null, "myCol"),
        "hotTier", new SegmentAssignmentConfig(null, "otherCol")
    ));
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePartitionColumnConsistency(tableConfig));
    assertEquals(e.getMessage(), expectedMessage);
    tableConfig.setSegmentAssignmentConfigMap(Map.of(offlineKey, new SegmentAssignmentConfig(null, "myCol")));
    tableConfig.setInstanceAssignmentConfigMap(Map.of(offlineKey, createInstanceAssignmentConfig("otherCol")));
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePartitionColumnConsistency(tableConfig));
    assertEquals(e.getMessage(), expectedMessage);
    tableConfig.setInstanceAssignmentConfigMap(null);
    tableConfig.getValidationConfig().setReplicaGroupStrategyConfig(new ReplicaGroupStrategyConfig("otherCol", 1));
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validatePartitionColumnConsistency(tableConfig));
    assertEquals(e.getMessage(), expectedMessage);
  }

  @SuppressWarnings("removal")
  @Test
  public void testGetPartitionColumn() {
    String offlineKey = InstancePartitionsType.OFFLINE.name();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setSegmentAssignmentConfigMap(Map.of(offlineKey, new SegmentAssignmentConfig(null, PARTITION_COLUMN)))
        .setInstanceAssignmentConfigMap(Map.of(offlineKey, createInstanceAssignmentConfig("instanceAssignmentCol")))
        .build();
    tableConfig.getValidationConfig().setReplicaGroupStrategyConfig(new ReplicaGroupStrategyConfig("legacyCol", 1));

    // The segment assignment config takes precedence over the deprecated configs of existing tables
    assertEquals(TableConfigUtils.getPartitionColumn(tableConfig), PARTITION_COLUMN);
    tableConfig.setSegmentAssignmentConfigMap(Map.of(offlineKey, new SegmentAssignmentConfig(null, null)));
    assertEquals(TableConfigUtils.getPartitionColumn(tableConfig), "instanceAssignmentCol");
    tableConfig.setInstanceAssignmentConfigMap(null);
    assertEquals(TableConfigUtils.getPartitionColumn(tableConfig), "legacyCol");
    tableConfig.getValidationConfig().setReplicaGroupStrategyConfig(new ReplicaGroupStrategyConfig("", 1));
    assertNull(TableConfigUtils.getPartitionColumn(tableConfig));
  }

  @Test
  public void testUnknownSkipTokenCannotBypassValidation() {
    for (String value : List.of("ACTIVE_TASKS", "TASK,ACTIVE_TASKS", "ALL,ACTIVE_TASKS", "active_tasks")) {
      expectThrows(IllegalArgumentException.class, () -> TableConfigUtils.parseTypesToSkipString(value));
    }
    assertEquals(TableConfigUtils.parseTypesToSkipString(" task , TASK "), EnumSet.of(ValidationType.TASK));
  }

  @Test
  public void testParseTypesToSkipString() {
    assertNull(TableConfigUtils.parseTypesToSkipString(null));
    assertNull(TableConfigUtils.parseTypesToSkipString(" "));
    assertEquals(TableConfigUtils.parseTypesToSkipString("task, Instance_Assignment"),
        EnumSet.of(ValidationType.TASK, ValidationType.INSTANCE_ASSIGNMENT));
    expectThrows(IllegalArgumentException.class, () -> TableConfigUtils.parseTypesToSkipString("TASK,UNKNOWN"));

    // A validation type is skipped when the types to skip contain it or ALL
    assertTrue(ValidationType.TASK.isSkipped(EnumSet.of(ValidationType.TASK)));
    assertTrue(ValidationType.TASK.isSkipped(EnumSet.of(ValidationType.ALL)));
    assertFalse(ValidationType.TASK.isSkipped(EnumSet.of(ValidationType.UPSERT)));
    assertFalse(ValidationType.TASK.isSkipped(null));
  }

  @Test
  public void testValidateSkipUpsertAndDedup() {
    // Upsert and dedup tables require primary key columns, which the schema does not have
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    String noPrimaryKeyMessage = "Upsert/Dedup table must have primary key columns in the schema";

    TableConfig upsertTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setStreamConfigs(getStreamConfigs())
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    IllegalStateException e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(upsertTableConfig, schema, EnumSet.of(ValidationType.DEDUP)));
    assertEquals(e.getMessage(), noPrimaryKeyMessage);
    TableConfigUtils.validate(upsertTableConfig, schema, EnumSet.of(ValidationType.UPSERT));

    TableConfig dedupTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setStreamConfigs(getStreamConfigs())
        .setDedupConfig(new DedupConfig())
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(dedupTableConfig, schema, EnumSet.of(ValidationType.UPSERT)));
    assertEquals(e.getMessage(), noPrimaryKeyMessage);
    TableConfigUtils.validate(dedupTableConfig, schema, EnumSet.of(ValidationType.DEDUP));

    // A table cannot enable both upsert and dedup, even when both validations are skipped
    TableConfig upsertAndDedupTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setStreamConfigs(getStreamConfigs())
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setDedupConfig(new DedupConfig())
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    EnumSet<ValidationType> skipUpsertAndDedup = EnumSet.of(ValidationType.UPSERT, ValidationType.DEDUP);
    e = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validate(upsertAndDedupTableConfig, schema, skipUpsertAndDedup));
    assertEquals(e.getMessage(), "A table can have either Upsert or Dedup enabled, but not both");
  }

  @DataProvider(name = "tableTypeTestDataProvider")
  public Object[][] tableTypeTestDataProvider() {
    return new Object[][]{
        {TableType.OFFLINE},
        {TableType.REALTIME}
    };
  }

  @Test(dataProvider = "tableTypeTestDataProvider")
  public void testIsRelevantToTenant(TableType tableType) {
    // Test 1: Basic server tenant relevance
    TableConfig tableConfig = new TableConfigBuilder(tableType)
        .setTableName(TABLE_NAME)
        .setServerTenant("serverTenant")
        .setBrokerTenant("brokerTenant")
        .build();

    assertTrue(TableConfigUtils.isRelevantToTenant(tableConfig, "serverTenant"));
    assertFalse(TableConfigUtils.isRelevantToTenant(tableConfig, "otherTenant"));
    assertFalse(TableConfigUtils.isRelevantToTenant(tableConfig,
        "brokerTenant")); // broker tenant not relevant for server operations

    // Test 2: Tag override configs
    TagOverrideConfig tagOverrideConfig = new TagOverrideConfig("customConsuming_REALTIME", "customCompleted_OFFLINE");
    tableConfig = new TableConfigBuilder(tableType)
        .setTableName(TABLE_NAME)
        .setTagOverrideConfig(tagOverrideConfig)
        .setServerTenant("serverTenant")
        .setBrokerTenant("brokerTenant")
        .build();

    assertTrue(TableConfigUtils.isRelevantToTenant(tableConfig, "serverTenant"));
    assertTrue(TableConfigUtils.isRelevantToTenant(tableConfig, "customConsuming"));
    assertTrue(TableConfigUtils.isRelevantToTenant(tableConfig, "customCompleted"));
    assertFalse(TableConfigUtils.isRelevantToTenant(tableConfig, "otherTenant"));

    // Test 3: Instance assignment configs
    String tagSuffix = tableType == TableType.OFFLINE ? "_OFFLINE" : "_REALTIME";
    InstanceTagPoolConfig tagPoolConfig = new InstanceTagPoolConfig("tag" + tagSuffix, false, 0, null);
    InstanceReplicaGroupPartitionConfig replicaGroupPartitionConfig =
        new InstanceReplicaGroupPartitionConfig(false, 0, 0, 0, 0, 0, false, null);
    InstanceAssignmentConfig instanceAssignmentConfig =
        new InstanceAssignmentConfig(tagPoolConfig, null, replicaGroupPartitionConfig, null, false);

    Map<String, InstanceAssignmentConfig> instanceAssignmentConfigMap = new HashMap<>();
    instanceAssignmentConfigMap.put(tableType.name(), instanceAssignmentConfig);

    tableConfig = new TableConfigBuilder(tableType)
        .setTableName(TABLE_NAME)
        .setServerTenant("serverTenant")
        .setBrokerTenant("brokerTenant")
        .setInstanceAssignmentConfigMap(instanceAssignmentConfigMap)
        .build();

    assertTrue(TableConfigUtils.isRelevantToTenant(tableConfig, "serverTenant"));
    assertTrue(TableConfigUtils.isRelevantToTenant(tableConfig, "tag"));
    assertFalse(TableConfigUtils.isRelevantToTenant(tableConfig, "otherTenant"));

    // Test 4: Tier configs
    TierConfig tierConfig =
        new TierConfig("tier", TierFactory.TIME_SEGMENT_SELECTOR_TYPE.toLowerCase(), "40d", null,
            TierFactory.PINOT_SERVER_STORAGE_TYPE, "tierTag" + tagSuffix, null, null);
    List<TierConfig> tierConfigs = List.of(tierConfig);

    tableConfig = new TableConfigBuilder(tableType)
        .setTableName(TABLE_NAME)
        .setServerTenant("serverTenant")
        .setBrokerTenant("brokerTenant")
        .setTierConfigList(tierConfigs)
        .build();

    assertTrue(TableConfigUtils.isRelevantToTenant(tableConfig, "serverTenant"));
    assertTrue(TableConfigUtils.isRelevantToTenant(tableConfig, "tierTag"));
    assertFalse(TableConfigUtils.isRelevantToTenant(tableConfig, "otherTenant"));
  }

  @Test
  public void testValidateTierConfigsForDedupTable() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    // Validate that table's timeColumn must be used as dedupTimeColumn.
    DedupConfig dedupConfig = new DedupConfig();
    dedupConfig.setDedupTimeColumn("foo");
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setDedupConfig(dedupConfig)
        .build();
    try {
      TableConfigUtils.validateTTLAndTierConfigsForDedupTable(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "DedupTimeColumn: foo is different from table's timeColumn: timeColumn");
    }
    // Validate that time based segment selector must be used by tiers.
    dedupConfig = new DedupConfig();
    dedupConfig.setMetadataTTL(100);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setDedupConfig(dedupConfig)
        .setTierConfigList(List.of(new TierConfig("tier1", TierFactory.FIXED_SEGMENT_SELECTOR_TYPE, "", null,
            TierFactory.PINOT_SERVER_STORAGE_TYPE.toLowerCase(), "tier1_tag_OFFLINE", null, null)))
        .build();
    try {
      TableConfigUtils.validateTTLAndTierConfigsForDedupTable(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "Time based segment selector is required but tier: tier1 uses selector: fixed");
    }
    // Validate that TTL must be smaller than min of segment ages of all segment selectors.
    // Changing timeColumn time units to make sure TTL is converted to millisecond properly.
    dedupConfig = new DedupConfig();
    dedupConfig.setMetadataTTL(100);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setDedupConfig(dedupConfig)
        .setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "50s", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE.toLowerCase(), "tier1_tag_OFFLINE", null, null),
            new TierConfig("tier2", TierFactory.TIME_SEGMENT_SELECTOR_TYPE.toLowerCase(), "100s", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier2_tag_OFFLINE", null, null)))
        .build();
    // Got TTL=100ms vs. minAge=50s, testing with timeColumn of ms/epoch
    TableConfigUtils.validateTTLAndTierConfigsForDedupTable(tableConfig, schema);
    // Got TTL=100s vs. minAge=50s, testing with timeColumn of sec/epoch
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:SECONDS:EPOCH", "1:SECONDS")
        .build();
    try {
      TableConfigUtils.validateTTLAndTierConfigsForDedupTable(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "MetadataTTL: 100000(ms) must be smaller than the minimum segmentAge: 50000(ms)");
    }
    // Got TTL=50000ms vs. minAge=50000ms, testing with timeColumn of timestamp type
    dedupConfig = new DedupConfig();
    dedupConfig.setMetadataTTL(50000);
    tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setDedupConfig(dedupConfig)
        .setTierConfigList(List.of(
            new TierConfig("tier1", TierFactory.TIME_SEGMENT_SELECTOR_TYPE, "50s", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE.toLowerCase(), "tier1_tag_OFFLINE", null, null),
            new TierConfig("tier2", TierFactory.TIME_SEGMENT_SELECTOR_TYPE.toLowerCase(), "100s", null,
                TierFactory.PINOT_SERVER_STORAGE_TYPE, "tier2_tag_OFFLINE", null, null)))
        .build();
    schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("myCol", DataType.STRING)
        .addDateTime(TIME_COLUMN, DataType.TIMESTAMP, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
    try {
      TableConfigUtils.validateTTLAndTierConfigsForDedupTable(tableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertEquals(e.getMessage(), "MetadataTTL: 50000(ms) must be smaller than the minimum segmentAge: 50000(ms)");
    }
  }

  @Test
  public void testValidateTaskConfigConflict() {
    // Test that minNumSegmentsPerTask=1 with both UpsertCompactMergeTask and UpsertCompactionTask configured fails
    Map<String, String> upsertCompactMergeConfig = new HashMap<>();
    upsertCompactMergeConfig.put("bufferTimePeriod", "5d");
    upsertCompactMergeConfig.put("minNumSegmentsPerTask", "1");

    Map<String, String> upsertCompactionConfig = new HashMap<>();
    upsertCompactionConfig.put("bufferTimePeriod", "5d");

    Map<String, Map<String, String>> taskTypeConfigsMap = new HashMap<>();
    taskTypeConfigsMap.put("UpsertCompactMergeTask", upsertCompactMergeConfig);
    taskTypeConfigsMap.put("UpsertCompactionTask", upsertCompactionConfig);

    TableConfig tableConfigWithConflict = new TableConfigBuilder(TableType.REALTIME)
        .setTableName(TABLE_NAME)
        .setTaskConfig(new org.apache.pinot.spi.config.table.TableTaskConfig(taskTypeConfigsMap))
        .build();

    assertThrows(IllegalStateException.class, () -> TableConfigUtils.validateTaskConfig(tableConfigWithConflict));

    // Test that minNumSegmentsPerTask=2 with both tasks configured passes
    upsertCompactMergeConfig.put("minNumSegmentsPerTask", "2");
    taskTypeConfigsMap.put("UpsertCompactMergeTask", upsertCompactMergeConfig);

    TableConfig tableConfigValid = new TableConfigBuilder(TableType.REALTIME)
        .setTableName(TABLE_NAME)
        .setTaskConfig(new org.apache.pinot.spi.config.table.TableTaskConfig(taskTypeConfigsMap))
        .build();

    // Should not throw
    TableConfigUtils.validateTaskConfig(tableConfigValid);

    // Test that only UpsertCompactMergeTask with minNumSegmentsPerTask=1 (without UpsertCompactionTask) passes
    taskTypeConfigsMap.remove("UpsertCompactionTask");
    upsertCompactMergeConfig.put("minNumSegmentsPerTask", "1");
    taskTypeConfigsMap.put("UpsertCompactMergeTask", upsertCompactMergeConfig);

    TableConfig tableConfigOnlyCompactMerge = new TableConfigBuilder(TableType.REALTIME)
        .setTableName(TABLE_NAME)
        .setTaskConfig(new org.apache.pinot.spi.config.table.TableTaskConfig(taskTypeConfigsMap))
        .build();

    // Should not throw
    TableConfigUtils.validateTaskConfig(tableConfigOnlyCompactMerge);
  }

  @Test
  public void testValidatePostPartialUpsertTransformConfigs() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("pk", DataType.STRING)
        .addMetric("score", DataType.DOUBLE)
        .addMetric("bonus", DataType.DOUBLE)
        .addMetric("total", DataType.DOUBLE)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("pk"))
        .build();
    Map<String, String> streamConfigs = getStreamConfigs();

    // Valid config should pass
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    upsertConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("total", "plus(score,bonus)")));
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(upsertConfig)
        .setNullHandlingEnabled(true)
        .setStreamConfigs(streamConfigs)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    TableConfigUtils.validateUpsertConfig(tableConfig, schema);

    // postPartialUpsertTransformConfigs on FULL upsert should fail
    UpsertConfig fullUpsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    fullUpsertConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("total", "plus(score,bonus)")));
    TableConfig fullTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(fullUpsertConfig)
        .setStreamConfigs(streamConfigs)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(fullTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("PARTIAL"));
    }

    // Duplicate transform column should fail
    UpsertConfig dupConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    dupConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("total", "plus(score,bonus)"),
            new TransformConfig("total", "minus(score,bonus)")));
    TableConfig dupTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(dupConfig).setStreamConfigs(streamConfigs).setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(dupTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("Duplicate"));
    }

    // Destination column not in schema should fail
    UpsertConfig missingColConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    missingColConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("nonExistent", "plus(score,bonus)")));
    TableConfig missingColTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(missingColConfig)
        .setStreamConfigs(streamConfigs)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(missingColTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("must be present in the schema"));
    }

    // Self-referencing transform function should fail
    UpsertConfig selfRefConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    selfRefConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("total", "plus(total,bonus)")));
    TableConfig selfRefTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(selfRefConfig).setStreamConfigs(streamConfigs).setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(selfRefTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("cannot contain the destination column"));
    }

    // Transform targeting primary key column should fail
    UpsertConfig pkConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    pkConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("pk", "concat(score,bonus)")));
    TableConfig pkTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(pkConfig).setStreamConfigs(streamConfigs).setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(pkTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("primary key column"));
    }

    // Transform targeting comparison column should fail
    UpsertConfig compConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    compConfig.setComparisonColumns(List.of(TIME_COLUMN));
    compConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig(TIME_COLUMN, "plus(score,bonus)")));
    TableConfig compTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(compConfig).setStreamConfigs(streamConfigs).setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(compTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("comparison column"));
    }

    // Transform targeting delete record column should fail
    UpsertConfig deleteColConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    deleteColConfig.setDeleteRecordColumn("score");
    deleteColConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("score", "plus(bonus,total)")));
    TableConfig deleteColTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(deleteColConfig)
        .setStreamConfigs(streamConfigs)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(deleteColTableConfig, schema);
      fail();
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("delete record column"));
    }

    // Transform targeting out-of-order record column should fail
    Schema schemaWithBool = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("pk", DataType.STRING)
        .addMetric("score", DataType.DOUBLE)
        .addMetric("bonus", DataType.DOUBLE)
        .addMetric("total", DataType.DOUBLE)
        .addSingleValueDimension("isOoo", DataType.BOOLEAN)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("pk"))
        .build();
    UpsertConfig oooColConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    oooColConfig.setOutOfOrderRecordColumn("isOoo");
    oooColConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("isOoo", "plus(bonus,total)")));
    TableConfig oooColTableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(oooColConfig).setStreamConfigs(streamConfigs).setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
    try {
      TableConfigUtils.validateUpsertConfig(oooColTableConfig, schemaWithBool);
      fail();
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("out-of-order record column"));
    }
  }

  @Test
  public void testPostPartialUpsertTransformVolatility() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("pk", DataType.STRING)
        .addMetric("total", DataType.DOUBLE)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("pk"))
        .build();
    Map<String, String> streamConfigs = getStreamConfigs();

    TableConfig nonDeterministicConfig = buildPostPartialUpsertTransformTableConfig(streamConfigs, "now()");
    IllegalStateException nonDeterministicError = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateUpsertConfig(nonDeterministicConfig, schema));
    assertTrue(nonDeterministicError.getMessage().contains("Function 'now' has VOLATILE volatility"));

    TableConfig existingConfig = buildPostPartialUpsertTransformTableConfig(streamConfigs, "now()");
    TableConfigUtils.validateUpsertConfig(nonDeterministicConfig, schema, existingConfig);

    TableConfig changedConfig = buildPostPartialUpsertTransformTableConfig(streamConfigs, "plus(now(), 1)");
    nonDeterministicError = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateUpsertConfig(changedConfig, schema, existingConfig));
    assertTrue(nonDeterministicError.getMessage().contains("Function 'now' has VOLATILE volatility"));

    TableConfig randomConfig = buildPostPartialUpsertTransformTableConfig(streamConfigs, "rand()");
    nonDeterministicError = expectThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateUpsertConfig(randomConfig, schema));
    assertTrue(nonDeterministicError.getMessage().contains("Function 'rand' has VOLATILE volatility"));

    TableConfig seededRandomConfig = buildPostPartialUpsertTransformTableConfig(streamConfigs, "rand(123)");
    TableConfigUtils.validateUpsertConfig(seededRandomConfig, schema);
  }

  @DataProvider
  public Object[][] groovyConfigsAndSkipTypes() {
    List<Object[]> cases = new ArrayList<>();
    for (TableConfig tableConfig : groovyTableConfigs("Groovy({6 * 7})", "generateColumn")) {
      for (ValidationType skipType : List.of(ValidationType.ALL, ValidationType.UPSERT)) {
        cases.add(new Object[]{tableConfig, EnumSet.of(skipType)});
      }
    }
    // Readers resolve templates, so a default value is an expression too.
    for (TableConfig tableConfig : groovyTableConfigs("${unset.test.variable:Groovy({6 * 7})}",
        "${unset.test.variable:generateColumn}")) {
      cases.add(new Object[]{tableConfig, EnumSet.of(ValidationType.ALL)});
    }
    return cases.toArray(new Object[0][]);
  }

  private List<TableConfig> groovyTableConfigs(String script, String enricherType) {
    IngestionConfig filter = new IngestionConfig();
    filter.setFilterConfig(new FilterConfig(script));
    IngestionConfig transform = new IngestionConfig();
    transform.setTransformConfigs(List.of(new TransformConfig("total", script)));
    IngestionConfig enrichment = new IngestionConfig();
    enrichment.setEnrichmentConfigs(List.of(new EnrichmentConfig(enricherType,
        JsonUtils.newObjectNode().set("fieldToFunctionMap", JsonUtils.newObjectNode().put("total", script)), true)));
    List<TableConfig> tableConfigs = new ArrayList<>();
    for (IngestionConfig ingestionConfig : List.of(filter, transform, enrichment)) {
      tableConfigs.add(new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
          .setIngestionConfig(ingestionConfig).build());
    }
    tableConfigs.add(buildPostPartialUpsertTransformTableConfig(getStreamConfigs(), script));
    return tableConfigs;
  }

  private static Schema groovyTableSchema() {
    return new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("pk", DataType.STRING)
        .addMetric("total", DataType.DOUBLE)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .setPrimaryKeyColumns(List.of("pk"))
        .build();
  }

  @Test(dataProvider = "groovyConfigsAndSkipTypes")
  public void testDisabledGroovyIsRejectedWhateverIsSkipped(TableConfig tableConfig,
      EnumSet<ValidationType> skipTypes) {
    Schema schema = groovyTableSchema();
    TableConfigUtils.setDisableGroovy(true);
    try {
      RuntimeException e = expectThrows(RuntimeException.class,
          () -> TableConfigUtils.validateUnresolved(tableConfig, schema, skipTypes, null));
      assertTrue(e.getMessage().contains("Groovy"), e.getMessage());
    } finally {
      TableConfigUtils.setDisableGroovy(false);
    }
    TableConfigUtils.validateUnresolved(tableConfig, schema, skipTypes, null);
  }

  /// Each server resolves the stored template on its own, so one without the variable uses the default value.
  @Test
  public void testDisabledGroovyIsRejectedInTemplateValueOrDefault() {
    String scriptKey = "TableConfigUtilsTest.script";
    String groovyKey = "TableConfigUtilsTest.groovyScript";
    String typeKey = "TableConfigUtilsTest.enricherType";
    Schema schema = groovyTableSchema();
    List<TableConfig> tableConfigs =
        new ArrayList<>(groovyTableConfigs("${" + scriptKey + ":Groovy({6 * 7})}", "generateColumn"));
    tableConfigs.addAll(groovyTableConfigs("Groovy({6 * 7})", "${" + typeKey + ":generateColumn}"));
    tableConfigs.addAll(groovyTableConfigs("${" + groovyKey + ":plus(3, 4)}", "generateColumn"));
    System.setProperty(scriptKey, "plus(1, 2)");
    System.setProperty(groovyKey, "Groovy({6 * 7})");
    System.setProperty(typeKey, "clpEnricher");
    TableConfigUtils.setDisableGroovy(true);
    try {
      for (TableConfig tableConfig : tableConfigs) {
        RuntimeException e = expectThrows(RuntimeException.class,
            () -> TableConfigUtils.validateUnresolved(tableConfig, schema, EnumSet.of(ValidationType.ALL), null, true));
        assertTrue(e.getMessage().contains("Groovy"), e.getMessage());
      }
      for (TableConfig tableConfig : groovyTableConfigs("${" + scriptKey + ":plus(3, 4)}", "generateColumn")) {
        TableConfigUtils.validateUnresolved(tableConfig, schema, EnumSet.of(ValidationType.ALL), null, true);
      }
    } finally {
      TableConfigUtils.setDisableGroovy(false);
      System.clearProperty(scriptKey);
      System.clearProperty(groovyKey);
      System.clearProperty(typeKey);
    }
  }

  /// Schema updates and tuners validate configs that were resolved when they were read, so they must not be resolved
  /// again.
  @Test
  public void testDisabledGroovyIsRejectedInResolvedConfigs()
      throws IOException {
    Schema schema = groovyTableSchema();
    UpsertConfig inactive = new UpsertConfig(UpsertConfig.Mode.NONE);
    inactive.setPostPartialUpsertTransformConfigs(List.of(new TransformConfig("total", "$${unset.test.variable}")));
    TableConfig inactiveUpsert = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setUpsertConfig(inactive).build();
    TableConfig consumingTier = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setStreamConfigs(getStreamConfigs()).setUpsertConfig(inactive).build();
    consumingTier.getIndexingConfig()
        .setTierOverwrites(JsonUtils.stringToJsonNode("{\"consuming\": {\"invertedIndexColumns\": [\"pk\"]}}"));
    TableConfigUtils.setDisableGroovy(true);
    try {
      for (TableConfig tableConfig : List.of(inactiveUpsert, consumingTier)) {
        SchemaUtils.validate(schema, List.of(ConfigUtils.applyConfigWithEnvVariablesAndSystemProperties(tableConfig)));
      }
      String groovyTemplate = "${unset.test.variable:Groovy({6 * 7})}";
      List<TableConfig> tableConfigs =
          new ArrayList<>(groovyTableConfigs(groovyTemplate, "${unset.test.variable:generateColumn}"));
      inactive.setPostPartialUpsertTransformConfigs(List.of(new TransformConfig("total", groovyTemplate)));
      tableConfigs.add(inactiveUpsert);
      for (TableConfig tableConfig : tableConfigs) {
        TableConfig stored = ConfigUtils.applyConfigWithEnvVariablesAndSystemProperties(tableConfig);
        IllegalStateException e =
            expectThrows(IllegalStateException.class, () -> SchemaUtils.validate(schema, List.of(stored)));
        assertTrue(e.getMessage().contains("Groovy"), e.getMessage());
        expectThrows(RuntimeException.class,
            () -> TableConfigUtils.validate(stored, schema, EnumSet.of(ValidationType.ALL)));
      }
    } finally {
      TableConfigUtils.setDisableGroovy(false);
    }
  }

  /// Schema updates and tuners validate configs that were resolved when they were read.
  @Test
  public void testDisabledGroovyLeavesOtherTemplatesUnresolved() {
    Schema schema = groovyTableSchema();
    TableConfig escaped = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setCustomConfig(new TableCustomConfig(Map.of("password", "$${unset.test.variable}"))).build();
    TableConfigUtils.setDisableGroovy(true);
    try {
      TableConfigUtils.validateUnresolved(escaped, schema, null, null);
      TableConfig stored = ConfigUtils.applyConfigWithEnvVariablesAndSystemProperties(escaped);
      TableConfigUtils.validate(stored, schema);
      SchemaUtils.validate(schema, List.of(stored));
    } finally {
      TableConfigUtils.setDisableGroovy(false);
    }
  }

  @Test
  public void testNullTransformAndEnrichmentEntriesAreRejected() {
    IngestionConfig transform = new IngestionConfig();
    transform.setTransformConfigs(Collections.singletonList(null));
    IngestionConfig enrichment = new IngestionConfig();
    enrichment.setEnrichmentConfigs(Collections.singletonList(null));
    IngestionConfig function = new IngestionConfig();
    function.setEnrichmentConfigs(List.of(new EnrichmentConfig("generateColumn",
        JsonUtils.newObjectNode().set("fieldToFunctionMap", JsonUtils.newObjectNode().putNull("total")), false)));
    TableConfig upsert = buildPostPartialUpsertTransformTableConfig(getStreamConfigs(), "total");
    upsert.getUpsertConfig().setPostPartialUpsertTransformConfigs(Collections.singletonList(null));
    Map<String, TableConfig> tableConfigs = Map.of(
        "transformConfigs", new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
            .setIngestionConfig(transform).build(),
        "enrichmentConfigs", new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
            .setIngestionConfig(enrichment).build(),
        "fieldToFunctionMap", new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
            .setIngestionConfig(function).build(),
        "postPartialUpsertTransformConfigs", upsert);
    Schema schema = groovyTableSchema();
    TableConfigUtils.setDisableGroovy(true);
    try {
      tableConfigs.forEach((list, tableConfig) -> {
        for (EnumSet<ValidationType> skipTypes : List.of(EnumSet.noneOf(ValidationType.class),
            EnumSet.of(ValidationType.ALL))) {
          IllegalArgumentException e = expectThrows(IllegalArgumentException.class,
              () -> TableConfigUtils.validate(tableConfig, schema, skipTypes));
          assertEquals(e.getMessage(), list + " must not contain a null entry");
        }
      });
    } finally {
      TableConfigUtils.setDisableGroovy(false);
    }
  }

  /// The Groovy check must not bring back enricher validation that the caller asked to skip.
  @Test
  public void testDisabledGroovyKeepsOtherEnricherValidationSkippable() {
    Map<EnrichmentConfig, String> errors = Map.of(
        new EnrichmentConfig("unknownEnricher", null, true), "No record enricher found for type: unknownEnricher",
        new EnrichmentConfig("generateColumn", JsonUtils.newObjectNode().put("fieldToFunctionMap", "not a map"), true),
        "Failed to parse custom function enricher config");
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("pk", DataType.STRING).build();
    TableConfigUtils.setDisableGroovy(true);
    try {
      errors.forEach((enrichmentConfig, error) -> {
        IngestionConfig ingestionConfig = new IngestionConfig();
        ingestionConfig.setEnrichmentConfigs(List.of(enrichmentConfig));
        TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
            .setIngestionConfig(ingestionConfig).build();
        TableConfigUtils.validate(tableConfig, schema, EnumSet.of(ValidationType.ALL));
        RuntimeException e =
            expectThrows(RuntimeException.class, () -> TableConfigUtils.validate(tableConfig, schema));
        assertTrue(e.getMessage().contains(error), e.getMessage());
      });
    } finally {
      TableConfigUtils.setDisableGroovy(false);
    }
  }

  private static TableConfig buildPostPartialUpsertTransformTableConfig(Map<String, String> streamConfigs,
      String transformFunction) {
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    upsertConfig.setPostPartialUpsertTransformConfigs(
        List.of(new TransformConfig("total", transformFunction)));
    return new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(upsertConfig)
        .setNullHandlingEnabled(true)
        .setStreamConfigs(streamConfigs)
        .setRoutingConfig(STRICT_REPLICA_ROUTING_CONFIG)
        .build();
  }

  @Test
  public void testValidateBackwardCompatibilityAllowsPartialUpsertStrategyChanges() {
    // Build two PARTIAL upsert table configs that differ only in partialUpsertStrategies and
    // defaultPartialUpsertStrategy. The relaxed validator must accept all of:
    //   - adding a strategy for a new column
    //   - changing a strategy on an existing column
    //   - removing a strategy on an existing column
    //   - changing the defaultPartialUpsertStrategy
    Map<String, UpsertConfig.Strategy> existingStrategies = new HashMap<>();
    existingStrategies.put("col_a", UpsertConfig.Strategy.INCREMENT);
    existingStrategies.put("col_b", UpsertConfig.Strategy.MAX);
    UpsertConfig existingUpsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    existingUpsertConfig.setPartialUpsertStrategies(existingStrategies);
    existingUpsertConfig.setDefaultPartialUpsertStrategy(UpsertConfig.Strategy.OVERWRITE);

    Map<String, UpsertConfig.Strategy> newStrategies = new HashMap<>();
    // col_a: INCREMENT → MAX (mutation)
    newStrategies.put("col_a", UpsertConfig.Strategy.MAX);
    // col_b: removed
    // col_c: new
    newStrategies.put("col_c", UpsertConfig.Strategy.UNION);
    UpsertConfig newUpsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    newUpsertConfig.setPartialUpsertStrategies(newStrategies);
    // default: OVERWRITE → APPEND (default change)
    newUpsertConfig.setDefaultPartialUpsertStrategy(UpsertConfig.Strategy.APPEND);

    TableConfig existingConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setUpsertConfig(existingUpsertConfig).build();
    TableConfig newConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setUpsertConfig(newUpsertConfig).build();

    List<String> violations = TableConfigUtils.validateBackwardCompatibility(newConfig, existingConfig);
    assertTrue(violations.isEmpty(),
        "Expected no violations for partial-upsert strategy and default-strategy changes, but got: " + violations);
  }

  @Test
  public void testValidateBackwardCompatibilityRejectsDeleteRecordColumnChange() {
    UpsertConfig existingUpsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    existingUpsertConfig.setDeleteRecordColumn("deleted");
    UpsertConfig newUpsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    newUpsertConfig.setDeleteRecordColumn("is_deleted");

    TableConfig existingConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setUpsertConfig(existingUpsertConfig).build();
    TableConfig newConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setUpsertConfig(newUpsertConfig).build();

    List<String> violations = TableConfigUtils.validateBackwardCompatibility(newConfig, existingConfig);
    assertEquals(violations.size(), 1);
    assertTrue(violations.get(0).contains("deleteRecordColumn"));

    // Adding deleteRecordColumn where none existed
    existingUpsertConfig.setDeleteRecordColumn(null);
    existingConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setUpsertConfig(existingUpsertConfig).build();
    violations = TableConfigUtils.validateBackwardCompatibility(newConfig, existingConfig);
    assertEquals(violations.size(), 1);
    assertTrue(violations.get(0).contains("deleteRecordColumn"));

    // Removing deleteRecordColumn
    violations = TableConfigUtils.validateBackwardCompatibility(existingConfig, newConfig);
    assertEquals(violations.size(), 1);
    assertTrue(violations.get(0).contains("deleteRecordColumn"));
  }

  @Test
  public void testValidateBackwardCompatibilityAllowsIdenticalUpsertConfig() {
    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.FULL);
    upsertConfig.setDeleteRecordColumn("deleted");

    TableConfig existingConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setUpsertConfig(upsertConfig).build();
    TableConfig newConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setUpsertConfig(upsertConfig).build();

    List<String> violations = TableConfigUtils.validateBackwardCompatibility(newConfig, existingConfig);
    assertTrue(violations.isEmpty(), "Expected no violations for identical config, but got: " + violations);
  }

  @Test
  public void testValidateBackwardCompatibilityNoViolationsForNonUpsertTables() {
    TableConfig existingConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).build();
    TableConfig newConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).build();

    List<String> violations = TableConfigUtils.validateBackwardCompatibility(newConfig, existingConfig);
    assertTrue(violations.isEmpty(), "Expected no violations for non-upsert tables, but got: " + violations);
  }

  private static TableConfig upsertTable(@Nullable SegmentPartitionConfig partition) {
    return new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME).setTimeColumnName(TIME_COLUMN)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL)).setSegmentPartitionConfig(partition).build();
  }

  private static SegmentPartitionConfig partition(String col, String fn, int n) {
    return new SegmentPartitionConfig(Map.of(col, new ColumnPartitionConfig(fn, n)));
  }

  @Test
  public void testNumPartitionsChangeRejected() {
    List<String> violations = TableConfigUtils.validateBackwardCompatibility(
        upsertTable(partition("myCol", "Murmur", 8)), upsertTable(partition("myCol", "Murmur", 4)));
    assertEquals(violations.size(), 1);
    assertTrue(violations.get(0).contains("numPartitions"));
  }

  @Test
  public void testDedupNumPartitionsChangeRejected() {
    TableConfig existing = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setDedupConfig(new DedupConfig())
        .setSegmentPartitionConfig(partition("myCol", "Murmur", 4)).build();
    TableConfig updated = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setDedupConfig(new DedupConfig())
        .setSegmentPartitionConfig(partition("myCol", "Murmur", 8)).build();
    assertEquals(TableConfigUtils.validateBackwardCompatibility(updated, existing).size(), 1);
  }

  @Test
  public void testAddAndRemovePartitionAllowed() {
    assertTrue(TableConfigUtils.validateBackwardCompatibility(
        upsertTable(partition("myCol", "Murmur", 4)), upsertTable(null)).isEmpty());
    assertTrue(TableConfigUtils.validateBackwardCompatibility(
        upsertTable(null), upsertTable(partition("myCol", "Murmur", 4))).isEmpty());
  }

  @Test
  public void testFunctionNameChangeAllowed() {
    assertTrue(TableConfigUtils.validateBackwardCompatibility(
        upsertTable(partition("myCol", "Modulo", 4)), upsertTable(partition("myCol", "Murmur", 4))).isEmpty());
  }

  @Test
  public void testNonUpsertUnchecked() {
    TableConfig plain = new TableConfigBuilder(TableType.REALTIME).setTableName(TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setSegmentPartitionConfig(partition("myCol", "Murmur", 8)).build();
    assertTrue(TableConfigUtils.validateBackwardCompatibility(plain, upsertTable(partition("myCol", "Murmur", 4)))
        .isEmpty());
  }

  @Test
  public void testValidateMaterializedViewInvariantsFlagRequiresOfflineAndTask() {
    TableConfig mvWithoutTask = new TableConfigBuilder(TableType.OFFLINE).setTableName("mv_test")
        .setIsMaterializedView(true).build();
    assertThrows(IllegalStateException.class, () -> TableConfigUtils.validateMaterializedViewInvariants(mvWithoutTask));

    TableConfig mvRealtime = new TableConfigBuilder(TableType.REALTIME).setTableName("mv_test")
        .setIsMaterializedView(true)
        .setTaskConfig(new org.apache.pinot.spi.config.table.TableTaskConfig(buildMaterializedViewTaskMap("SELECT 1")))
        .build();
    assertThrows(IllegalStateException.class, () -> TableConfigUtils.validateMaterializedViewInvariants(mvRealtime));
  }

  @Test
  public void testValidateMaterializedViewInvariantsTaskWithoutFlagRejected() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("mv_test")
        .setTaskConfig(new org.apache.pinot.spi.config.table.TableTaskConfig(
            buildMaterializedViewTaskMap("SELECT city FROM orders GROUP BY city")))
        .build();
    assertThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateMaterializedViewInvariants(tableConfig));
  }

  @Test
  public void testValidateMaterializedViewInvariantsTaskWithoutDefinedSqlRejected() {
    Map<String, Map<String, String>> taskTypeConfigsMap = new HashMap<>();
    taskTypeConfigsMap.put(org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask.TASK_TYPE,
        Map.of("bucketTimePeriod", "1d"));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("mv_test")
        .setTaskConfig(new org.apache.pinot.spi.config.table.TableTaskConfig(taskTypeConfigsMap))
        .build();
    assertThrows(IllegalStateException.class,
        () -> TableConfigUtils.validateMaterializedViewInvariants(tableConfig));
  }

  @Test
  public void testValidateBackwardCompatibilityMaterializedViewDefinedSqlImmutable() {
    String sql = "SELECT city FROM orders GROUP BY city";
    TableConfig existingConfig = buildMaterializedViewTableConfig(sql);
    TableConfig newConfig = buildMaterializedViewTableConfig("SELECT city, count(*) FROM orders GROUP BY city");

    List<String> violations = TableConfigUtils.validateBackwardCompatibility(newConfig, existingConfig);
    assertEquals(violations.size(), 1);
    assertTrue(violations.get(0).contains("definedSQL is immutable"));
  }

  @Test
  public void testCustomMaterializedViewTaskAndQueryAreImmutable() {
    String sql = "SELECT city FROM orders";
    Map<String, String> definition = Map.of(CommonConstants.MaterializedViewTask.DEFINED_SQL_KEY, sql);
    TableConfig existing = buildMaterializedViewTableConfig(sql);
    existing.setTaskConfig(new TableTaskConfig(Map.of("CustomRefresh", definition)));
    TableConfig update = buildMaterializedViewTableConfig(sql);
    assertFalse(TableConfigUtils.validateBackwardCompatibility(update, existing).isEmpty());
    update.setTaskConfig(new TableTaskConfig(Map.of("CustomRefresh",
        Map.of(CommonConstants.MaterializedViewTask.DEFINED_SQL_KEY, "SELECT price FROM orders"))));
    assertFalse(TableConfigUtils.validateBackwardCompatibility(update, existing).isEmpty());
    update.setTaskConfig(new TableTaskConfig(Map.of("CustomRefresh",
        Map.of(CommonConstants.MaterializedViewTask.DEFINED_SQL_KEY, sql, "schedule", "0 0 * * * ?"))));
    assertTrue(TableConfigUtils.validateBackwardCompatibility(update, existing).isEmpty());
  }

  @Test
  public void testValidateBackwardCompatibilityMaterializedViewFlagCannotChange() {
    String sql = "SELECT city FROM orders GROUP BY city";
    TableConfig existingConfig = buildMaterializedViewTableConfig(sql);
    TableConfig newConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("mv_test")
        .setTaskConfig(new org.apache.pinot.spi.config.table.TableTaskConfig(buildMaterializedViewTaskMap(sql)))
        .build();

    List<String> violations = TableConfigUtils.validateBackwardCompatibility(newConfig, existingConfig);
    assertEquals(violations.size(), 1);
    assertTrue(violations.get(0).contains("isMaterializedView"));
  }

  private static Map<String, Map<String, String>> buildMaterializedViewTaskMap(String definedSql) {
    Map<String, String> mvTaskConfig = new HashMap<>();
    mvTaskConfig.put(org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask.DEFINED_SQL_KEY, definedSql);
    Map<String, Map<String, String>> taskTypeConfigsMap = new HashMap<>();
    taskTypeConfigsMap.put(org.apache.pinot.spi.utils.CommonConstants.MaterializedViewTask.TASK_TYPE, mvTaskConfig);
    return taskTypeConfigsMap;
  }

  private static TableConfig buildMaterializedViewTableConfig(String definedSql) {
    return new TableConfigBuilder(TableType.OFFLINE).setTableName("mv_test")
        .setIsMaterializedView(true)
        .setTaskConfig(new org.apache.pinot.spi.config.table.TableTaskConfig(buildMaterializedViewTaskMap(definedSql)))
        .build();
  }

  @Test
  public void testValidateOpenStructSeparatorInColumnNames() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();

    // Valid: no '$' in any column name — OPEN_STRUCT and regular column both clean.
    Schema schema = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("event_type", DataType.STRING)
        .addOpenStruct("payload", Map.of())
        .build();
    TableConfigUtils.validate(tableConfig, schema);

    // Invalid: non-OPEN_STRUCT column contains '$'.
    Schema schemaWithDollarInNonOpenStruct = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("event$type", DataType.STRING)
        .addOpenStruct("payload", Map.of())
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schemaWithDollarInNonOpenStruct);
      fail("Should fail when a non-OPEN_STRUCT column contains the reserved '$' separator");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("event$type"));
    }

    // Invalid: OPEN_STRUCT parent name itself contains '$'. Without this check, a parent named
    // 'metrics$v2' would produce children 'metrics$v2$key', and parseParentColumn() would split
    // on the first '$' and return 'metrics' instead of 'metrics$v2', corrupting the name mapping.
    Schema schemaWithDollarInOpenStructParent = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("event_type", DataType.STRING)
        .addOpenStruct("metrics$v2", Map.of())
        .build();
    try {
      TableConfigUtils.validate(tableConfig, schemaWithDollarInOpenStructParent);
      fail("Should fail when an OPEN_STRUCT parent column name contains the reserved '$' separator");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage().contains("metrics$v2"));
    }
  }

  private static FieldConfig fieldConfigWithForwardEncoding(String column, FieldConfig.EncodingType encodingType) {
    return fieldConfigBuilderWithForwardEncoding(column, encodingType).build();
  }

  private static FieldConfig.Builder fieldConfigBuilderWithForwardEncoding(String column,
      FieldConfig.EncodingType encodingType) {
    return new FieldConfig.Builder(column).withIndexes(indexesWithForwardEncoding(encodingType));
  }

  private static ObjectNode indexesWithForwardEncoding(FieldConfig.EncodingType encodingType) {
    return withForwardEncoding(JsonUtils.newObjectNode(), encodingType);
  }

  private static ObjectNode withForwardEncoding(ObjectNode indexes, FieldConfig.EncodingType encodingType) {
    ObjectNode forward;
    if (indexes.has("forward") && indexes.get("forward").isObject()) {
      forward = (ObjectNode) indexes.get("forward");
    } else {
      forward = JsonUtils.newObjectNode();
      indexes.set("forward", forward);
    }
    forward.put("encodingType", encodingType.name());
    return indexes;
  }

  private static ObjectNode withForwardCompression(ObjectNode indexes, CompressionCodec compressionCodec) {
    ObjectNode forward;
    if (indexes.has("forward") && indexes.get("forward").isObject()) {
      forward = (ObjectNode) indexes.get("forward");
    } else {
      forward = JsonUtils.newObjectNode();
      indexes.set("forward", forward);
    }
    forward.put("compressionCodec", compressionCodec.name());
    return indexes;
  }

  private static ObjectNode indexesWithDisabledForwardIndex(FieldConfig.EncodingType encodingType) {
    return withForwardDisabled(indexesWithForwardEncoding(encodingType));
  }

  private static ObjectNode withForwardDisabled(ObjectNode indexes) {
    ObjectNode forward;
    if (indexes.has("forward") && indexes.get("forward").isObject()) {
      forward = (ObjectNode) indexes.get("forward");
    } else {
      forward = JsonUtils.newObjectNode();
      indexes.set("forward", forward);
    }
    forward.put("disabled", true);
    return indexes;
  }
}
