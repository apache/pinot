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
package org.apache.pinot.broker.routing.segmentpruner;

import java.sql.Timestamp;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.datamodel.serializer.ZNRecordSerializer;
import org.apache.helix.zookeeper.impl.client.ZkClient;
import org.apache.pinot.broker.routing.segmentmetadata.SegmentZkMetadataFetcher;
import org.apache.pinot.broker.routing.segmentpruner.interval.IntervalTree;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentPartitionMetadata;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.segment.spi.partition.metadata.ColumnPartitionMetadata;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.config.table.IndexingConfig;
import org.apache.pinot.spi.config.table.RoutingConfig;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.SegmentsValidationAndRetentionConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DateTimeFormatSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.stream.StreamConfigProperties;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.sql.parsers.CalciteSqlCompiler;
import org.mockito.Mockito;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


public class SegmentPrunerTest extends ControllerTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String OFFLINE_TABLE_NAME = "testTable_OFFLINE";
  private static final String REALTIME_TABLE_NAME = "testTable_REALTIME";
  private static final String PARTITION_COLUMN_1 = "memberId";
  private static final String PARTITION_COLUMN_2 = "memberName";
  private static final String TIME_COLUMN = "timeColumn";
  private static final String SDF_PATTERN = "yyyyMMdd";

  private static final String QUERY_1 = "SELECT * FROM testTable";
  private static final String QUERY_2 = "SELECT * FROM testTable WHERE memberId = 0";
  private static final String QUERY_3 = "SELECT * FROM testTable WHERE memberId IN (1, 2)";
  private static final String QUERY_4 = "SELECT * FROM testTable WHERE memberId = 0 AND memberName = 'xyz'";

  private static final String TIME_QUERY_1 = "SELECT * FROM testTable WHERE timeColumn = 40";
  private static final String TIME_QUERY_2 = "SELECT * FROM testTable WHERE timeColumn BETWEEN 20 AND 30";
  private static final String TIME_QUERY_3 = "SELECT * FROM testTable WHERE 30 < timeColumn AND timeColumn <= 50";
  private static final String TIME_QUERY_4 = "SELECT * FROM testTable WHERE timeColumn < 15 OR timeColumn > 45";
  private static final String TIME_QUERY_5 =
      "SELECT * FROM testTable WHERE timeColumn < 15 OR (60 < timeColumn AND timeColumn < 70)";
  private static final String TIME_QUERY_6 = "SELECT * FROM testTable WHERE timeColumn NOT BETWEEN 20 AND 30";
  private static final String TIME_QUERY_7 = "SELECT * FROM testTable WHERE NOT timeColumn > 30";
  private static final String TIME_QUERY_8 = "SELECT * FROM testTable WHERE timeColumn < 0 AND timeColumn > 0";

  private static final String SDF_QUERY_1 = "SELECT * FROM testTable WHERE timeColumn = 20200131";
  private static final String SDF_QUERY_2 = "SELECT * FROM testTable WHERE timeColumn BETWEEN 20200101 AND 20200331";
  private static final String SDF_QUERY_3 =
      "SELECT * FROM testTable WHERE 20200430 < timeColumn AND timeColumn < 20200630";
  private static final String SDF_QUERY_4 =
      "SELECT * FROM testTable WHERE timeColumn <= 20200101 OR timeColumn IN (20200201, 20200401)";
  private static final String SDF_QUERY_5 =
      "SELECT * FROM testTable WHERE timeColumn IN (20200101, 20200102) AND timeColumn >= 20200530";

  // Timestamp can be passed as string or long
  private static final String TIMESTAMP_QUERY_1 = "SELECT * FROM testTable WHERE timeColumn = '2020-01-31 00:00:00'";
  private static final String TIMESTAMP_QUERY_2 = String.format("SELECT * FROM testTable WHERE timeColumn = %d",
      Timestamp.valueOf("2020-01-31 00:00:00").getTime());
  private static final String TIMESTAMP_QUERY_3 =
      "SELECT * FROM testTable WHERE timeColumn BETWEEN '2020-01-01 00:00:00' AND '2020-03-31 00:00:00'";
  private static final String TIMESTAMP_QUERY_4 =
      String.format("SELECT * FROM testTable WHERE timeColumn BETWEEN %d AND %d",
          Timestamp.valueOf("2020-01-01 00:00:00").getTime(), Timestamp.valueOf("2020-03-31 00:00:00").getTime());
  private static final String TIMESTAMP_QUERY_5 =
      "SELECT * FROM testTable WHERE timeColumn <= '2020-01-01 00:00:00' OR timeColumn IN ('2020-02-01 00:00:00', "
          + "'2020-04-01 00:00:00')";
  private static final String TIMESTAMP_QUERY_6 =
      String.format("SELECT * FROM testTable WHERE timeColumn <= %d OR timeColumn IN (%d, %d)",
          Timestamp.valueOf("2020-01-01 00:00:00").getTime(), Timestamp.valueOf("2020-02-01 00:00:00").getTime(),
          Timestamp.valueOf("2020-04-01 00:00:00").getTime());

  // this is duplicate with KinesisConfig.STREAM_TYPE, while instead of use KinesisConfig.STREAM_TYPE directly, we
  // hardcode the value here to avoid pulling the entire pinot-kinesis module as dependency.
  private static final String KINESIS_STREAM_TYPE = "kinesis";

  private ZkClient _zkClient;
  private ZkHelixPropertyStore<ZNRecord> _propertyStore;

  @BeforeClass
  public void setUp() {
    startZk();
    _zkClient = new ZkClient(getZkUrl(), ZkClient.DEFAULT_SESSION_TIMEOUT, ZkClient.DEFAULT_CONNECTION_TIMEOUT,
        new ZNRecordSerializer());
    _propertyStore =
        new ZkHelixPropertyStore<>(new ZkBaseDataAccessor<>(_zkClient), "/SegmentPrunerTest/PROPERTYSTORE", null);
  }

  @AfterClass
  public void tearDown() {
    _zkClient.close();
    stopZk();
  }

  @Test
  public void testSegmentPrunerFactoryForPartitionPruner() {
    TableConfig tableConfig = mock(TableConfig.class);
    when(tableConfig.getTableName()).thenReturn(OFFLINE_TABLE_NAME);
    IndexingConfig indexingConfig = mock(IndexingConfig.class);
    when(tableConfig.getIndexingConfig()).thenReturn(indexingConfig);

    // Routing config is missing
    List<SegmentPruner> segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Segment pruner type is not configured
    RoutingConfig routingConfig = mock(RoutingConfig.class);
    when(tableConfig.getRoutingConfig()).thenReturn(routingConfig);
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Segment partition config is missing
    when(routingConfig.getSegmentPrunerTypes()).thenReturn(List.of(RoutingConfig.PARTITION_SEGMENT_PRUNER_TYPE));
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Column partition config is missing
    Map<String, ColumnPartitionConfig> columnPartitionConfigMap = new HashMap<>();
    when(indexingConfig.getSegmentPartitionConfig()).thenReturn(new SegmentPartitionConfig(columnPartitionConfigMap));
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Partition-aware segment pruner should be returned
    columnPartitionConfigMap.put(PARTITION_COLUMN_1, new ColumnPartitionConfig("Modulo", 5));
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 1);
    assertTrue(segmentPruners.get(0) instanceof SinglePartitionColumnSegmentPruner);

    // Multiple partition columns
    columnPartitionConfigMap.put(PARTITION_COLUMN_2, new ColumnPartitionConfig("Modulo", 5));
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 1);
    assertTrue(segmentPruners.get(0) instanceof MultiPartitionColumnsSegmentPruner);
    MultiPartitionColumnsSegmentPruner partitionSegmentPruner =
        (MultiPartitionColumnsSegmentPruner) segmentPruners.get(0);
    assertEquals(partitionSegmentPruner.getPartitionColumns(),
        Stream.of(PARTITION_COLUMN_1, PARTITION_COLUMN_2).collect(Collectors.toSet()));

    // Should be backward-compatible with legacy config
    columnPartitionConfigMap.remove(PARTITION_COLUMN_1);
    when(routingConfig.getSegmentPrunerTypes()).thenReturn(null);
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);
    when(tableConfig.getTableType()).thenReturn(TableType.OFFLINE);
    when(routingConfig.getRoutingTableBuilderName()).thenReturn(
        SegmentPrunerFactory.LEGACY_PARTITION_AWARE_OFFLINE_ROUTING);
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertTrue(segmentPruners.get(0) instanceof SinglePartitionColumnSegmentPruner);
    when(tableConfig.getTableType()).thenReturn(TableType.REALTIME);
    when(routingConfig.getRoutingTableBuilderName()).thenReturn(
        SegmentPrunerFactory.LEGACY_PARTITION_AWARE_REALTIME_ROUTING);
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 1);
    assertTrue(segmentPruners.get(0) instanceof SinglePartitionColumnSegmentPruner);
  }

  @Test
  public void testSegmentPrunerFactoryForTimeRangePruner() {
    TableConfig tableConfig = mock(TableConfig.class);
    when(tableConfig.getTableName()).thenReturn(OFFLINE_TABLE_NAME);

    // Routing config is missing
    List<SegmentPruner> segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Segment pruner type is not configured
    RoutingConfig routingConfig = mock(RoutingConfig.class);
    when(tableConfig.getRoutingConfig()).thenReturn(routingConfig);
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Validation config is missing
    when(routingConfig.getSegmentPrunerTypes()).thenReturn(List.of(RoutingConfig.TIME_SEGMENT_PRUNER_TYPE));
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Time column is missing
    SegmentsValidationAndRetentionConfig validationConfig = mock(SegmentsValidationAndRetentionConfig.class);
    when(tableConfig.getValidationConfig()).thenReturn(validationConfig);
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Schema is missing
    when(validationConfig.getTimeColumnName()).thenReturn(TIME_COLUMN);
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Field spec is missing
    Schema schema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME).build();
    ZKMetadataProvider.setSchema(_propertyStore, schema);
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 0);

    // Time range pruner should be returned
    schema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addDateTimeField(TIME_COLUMN, DataType.TIMESTAMP, "TIMESTAMP", "1:MILLISECONDS").build();
    ZKMetadataProvider.setSchema(_propertyStore, schema);
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, _propertyStore);
    assertEquals(segmentPruners.size(), 1);
    assertTrue(segmentPruners.get(0) instanceof TimeSegmentPruner);
  }

  @Test
  public void testSegmentPrunerFactoryForEmptySegmentPruner() {
    TableConfig tableConfig = mock(TableConfig.class);
    when(tableConfig.getTableName()).thenReturn(REALTIME_TABLE_NAME);
    IndexingConfig indexingConfig = mock(IndexingConfig.class);
    when(tableConfig.getIndexingConfig()).thenReturn(indexingConfig);
    RoutingConfig routingConfig = mock(RoutingConfig.class);
    when(tableConfig.getRoutingConfig()).thenReturn(routingConfig);
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);

    // When routingConfig is configured with EmptySegmentPruner, EmptySegmentPruner should be returned.
    when(routingConfig.getSegmentPrunerTypes()).thenReturn(List.of(RoutingConfig.EMPTY_SEGMENT_PRUNER_TYPE));
    List<SegmentPruner> segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, propertyStore);
    assertEquals(segmentPruners.size(), 1);
    assertTrue(segmentPruners.get(0) instanceof EmptySegmentPruner);

    // When indexingConfig is configured with Kinesis streaming, EmptySegmentPruner should be returned.
    when(indexingConfig.getStreamConfigs()).thenReturn(Map.of(StreamConfigProperties.STREAM_TYPE, KINESIS_STREAM_TYPE));
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, propertyStore);
    assertEquals(segmentPruners.size(), 1);
    assertTrue(segmentPruners.get(0) instanceof EmptySegmentPruner);

    // When streamIngestionConfig is configured with Kinesis streaming, EmptySegmentPruner should be returned.
    StreamIngestionConfig streamIngestionConfig = mock(StreamIngestionConfig.class);
    when(streamIngestionConfig.getStreamConfigMaps()).thenReturn(
        List.of(Map.of(StreamConfigProperties.STREAM_TYPE, KINESIS_STREAM_TYPE)));
    when(indexingConfig.getStreamConfigs()).thenReturn(Map.of(StreamConfigProperties.STREAM_TYPE, KINESIS_STREAM_TYPE));
    segmentPruners = SegmentPrunerFactory.getSegmentPruners(tableConfig, propertyStore);
    assertEquals(segmentPruners.size(), 1);
    assertTrue(segmentPruners.get(0) instanceof EmptySegmentPruner);
  }

  @Test
  public void testPartitionAwareSegmentPruner() {
    BrokerRequest brokerRequest1 = CalciteSqlCompiler.compileToBrokerRequest(QUERY_1);
    BrokerRequest brokerRequest2 = CalciteSqlCompiler.compileToBrokerRequest(QUERY_2);
    BrokerRequest brokerRequest3 = CalciteSqlCompiler.compileToBrokerRequest(QUERY_3);
    BrokerRequest brokerRequest4 = CalciteSqlCompiler.compileToBrokerRequest(QUERY_4);

    // NOTE: Ideal state and external view are not used in the current implementation
    IdealState idealState = Mockito.mock(IdealState.class);
    ExternalView externalView = Mockito.mock(ExternalView.class);

    SinglePartitionColumnSegmentPruner singlePartitionColumnSegmentPruner =
        new SinglePartitionColumnSegmentPruner(OFFLINE_TABLE_NAME, PARTITION_COLUMN_1);
    SegmentZkMetadataFetcher segmentZkMetadataFetcher =
        new SegmentZkMetadataFetcher(OFFLINE_TABLE_NAME, _propertyStore);
    segmentZkMetadataFetcher.register(singlePartitionColumnSegmentPruner);
    Set<String> onlineSegments = new HashSet<>();
    segmentZkMetadataFetcher.init(idealState, externalView, onlineSegments);

    Set<String> input = Set.of();
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest1, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest2, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest3, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest4, input), input);

    // Segments without metadata (not updated yet) should not be pruned
    String newSegment = "newSegment";
    onlineSegments.add(newSegment);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    input = Set.of(newSegment);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest1, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest2, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest3, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest4, input), input);

    // Segments without partition metadata should not be pruned
    String segmentWithoutPartitionMetadata = "segmentWithoutPartitionMetadata";
    ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, OFFLINE_TABLE_NAME,
        new SegmentZKMetadata(segmentWithoutPartitionMetadata));
    onlineSegments.add(segmentWithoutPartitionMetadata);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    input = Set.of(segmentWithoutPartitionMetadata);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest1, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest2, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest3, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest4, input), input);

    // Test different partition functions and number of partitions
    // 0 % 5 = 0; 1 % 5 = 1; 2 % 5 = 2
    String segment0 = "segment0";
    setSegmentZKPartitionMetadata(OFFLINE_TABLE_NAME, segment0, "Modulo", 5, 0);
    onlineSegments.add(segment0);
    // Murmur(0) % 4 = 0; Murmur(1) % 4 = 3; Murmur(2) % 4 = 0
    String segment1 = "segment1";
    setSegmentZKPartitionMetadata(OFFLINE_TABLE_NAME, segment1, "Murmur", 4, 0);
    onlineSegments.add(segment1);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    input = Set.of(segment0, segment1);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest1, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest2, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest3, input), Set.of(segment1));

    // Update partition metadata without refreshing should have no effect
    setSegmentZKPartitionMetadata(OFFLINE_TABLE_NAME, segment0, "Modulo", 4, 1);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest1, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest2, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest3, input), Set.of(segment1));
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest4, input), input);

    // Refresh the changed segment should update the segment pruner
    segmentZkMetadataFetcher.refreshSegment(segment0);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest1, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest2, input), Set.of(segment1));
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest3, input), input);
    assertEquals(singlePartitionColumnSegmentPruner.prune(brokerRequest4, input), Set.of(segment1));

    // Multi-column partitioned segment.
    MultiPartitionColumnsSegmentPruner multiPartitionColumnsSegmentPruner =
        new MultiPartitionColumnsSegmentPruner(OFFLINE_TABLE_NAME,
            Stream.of(PARTITION_COLUMN_1, PARTITION_COLUMN_2).collect(Collectors.toSet()));
    segmentZkMetadataFetcher = new SegmentZkMetadataFetcher(OFFLINE_TABLE_NAME, _propertyStore);
    segmentZkMetadataFetcher.register(multiPartitionColumnsSegmentPruner);
    segmentZkMetadataFetcher.init(idealState, externalView, onlineSegments);

    assertEquals(multiPartitionColumnsSegmentPruner.prune(brokerRequest1, input), input);
    assertEquals(multiPartitionColumnsSegmentPruner.prune(brokerRequest2, input), Set.of(segment1));
    assertEquals(multiPartitionColumnsSegmentPruner.prune(brokerRequest3, input), input);
    assertEquals(multiPartitionColumnsSegmentPruner.prune(brokerRequest4, input), Set.of(segment1));

    String segment2 = "segment2";
    Map<String, ColumnPartitionMetadata> columnPartitionMetadataMap = new HashMap<>();
    columnPartitionMetadataMap.put(PARTITION_COLUMN_1, new ColumnPartitionMetadata("Modulo", 4, Set.of(0), null));
    columnPartitionMetadataMap.put(PARTITION_COLUMN_2, new ColumnPartitionMetadata("BoundedColumnValue", 3, Set.of(1),
        Map.of("columnValues", "xyz|abc", "columnValuesDelimiter", "|")));
    setSegmentZKPartitionMetadata(OFFLINE_TABLE_NAME, segment2, columnPartitionMetadataMap);
    onlineSegments.add(segment2);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    input = Set.of(segment0, segment1, segment2);
    assertEquals(multiPartitionColumnsSegmentPruner.prune(brokerRequest1, input), input);
    assertEquals(multiPartitionColumnsSegmentPruner.prune(brokerRequest2, input), Set.of(segment1, segment2));
    assertEquals(multiPartitionColumnsSegmentPruner.prune(brokerRequest3, input), Set.of(segment0, segment1));
    assertEquals(multiPartitionColumnsSegmentPruner.prune(brokerRequest4, input), Set.of(segment1, segment2));
  }

  @Test
  public void testTimeSegmentPruner() {
    BrokerRequest brokerRequest1 = CalciteSqlCompiler.compileToBrokerRequest(QUERY_1);
    BrokerRequest brokerRequest2 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_1);
    BrokerRequest brokerRequest3 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_2);
    BrokerRequest brokerRequest4 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_3);
    BrokerRequest brokerRequest5 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_4);
    BrokerRequest brokerRequest6 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_5);
    BrokerRequest brokerRequest7 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_6);
    BrokerRequest brokerRequest8 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_7);
    BrokerRequest brokerRequest9 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_8);

    // NOTE: Ideal state and external view are not used in the current implementation
    IdealState idealState = Mockito.mock(IdealState.class);
    ExternalView externalView = Mockito.mock(ExternalView.class);

    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    DateTimeFieldSpec timeFieldSpec = new DateTimeFieldSpec(TIME_COLUMN, DataType.INT, "EPOCH|DAYS", "1:DAYS");
    TimeSegmentPruner segmentPruner = new TimeSegmentPruner(tableConfig, timeFieldSpec);
    SegmentZkMetadataFetcher segmentZkMetadataFetcher =
        new SegmentZkMetadataFetcher(REALTIME_TABLE_NAME, _propertyStore);
    segmentZkMetadataFetcher.register(segmentPruner);
    Set<String> onlineSegments = new HashSet<>();
    segmentZkMetadataFetcher.init(idealState, externalView, onlineSegments);

    Set<String> input = Set.of();
    assertEquals(segmentPruner.prune(brokerRequest1, input), input);
    assertEquals(segmentPruner.prune(brokerRequest2, input), input);
    assertEquals(segmentPruner.prune(brokerRequest3, input), input);
    assertEquals(segmentPruner.prune(brokerRequest4, input), input);
    assertEquals(segmentPruner.prune(brokerRequest5, input), input);
    assertEquals(segmentPruner.prune(brokerRequest6, input), input);
    assertEquals(segmentPruner.prune(brokerRequest7, input), input);
    assertEquals(segmentPruner.prune(brokerRequest8, input), input);
    assertEquals(segmentPruner.prune(brokerRequest9, input), input);

    // Segments without metadata (not updated yet) should not be pruned
    String newSegment = "newSegment";
    onlineSegments.add(newSegment);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    input = Set.of(newSegment);
    assertEquals(segmentPruner.prune(brokerRequest1, input), input);
    assertEquals(segmentPruner.prune(brokerRequest2, input), input);
    assertEquals(segmentPruner.prune(brokerRequest3, input), input);
    assertEquals(segmentPruner.prune(brokerRequest4, input), input);
    assertEquals(segmentPruner.prune(brokerRequest5, input), input);
    assertEquals(segmentPruner.prune(brokerRequest6, input), input);
    assertEquals(segmentPruner.prune(brokerRequest7, input), input);
    assertEquals(segmentPruner.prune(brokerRequest8, input), input);
    assertEquals(segmentPruner.prune(brokerRequest9, input), Set.of()); // Query with invalid range

    // Segments without time range metadata should not be pruned
    String segmentWithoutTimeRangeMetadata = "segmentWithoutTimeRangeMetadata";
    SegmentZKMetadata segmentZKMetadataWithoutTimeRangeMetadata =
        new SegmentZKMetadata(segmentWithoutTimeRangeMetadata);
    ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, REALTIME_TABLE_NAME,
        segmentZKMetadataWithoutTimeRangeMetadata);
    onlineSegments.add(segmentWithoutTimeRangeMetadata);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    assertEquals(segmentPruner.prune(brokerRequest1, input), input);
    assertEquals(segmentPruner.prune(brokerRequest2, input), input);
    assertEquals(segmentPruner.prune(brokerRequest3, input), input);
    assertEquals(segmentPruner.prune(brokerRequest4, input), input);
    assertEquals(segmentPruner.prune(brokerRequest5, input), input);
    assertEquals(segmentPruner.prune(brokerRequest6, input), input);
    assertEquals(segmentPruner.prune(brokerRequest7, input), input);
    assertEquals(segmentPruner.prune(brokerRequest8, input), input);
    assertEquals(segmentPruner.prune(brokerRequest9, input), Set.of()); // Query with invalid range

    // Test different time range
    String segment0 = "segment0";
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment0, 10, 60, TimeUnit.DAYS);
    onlineSegments.add(segment0);
    String segment1 = "segment1";
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment1, 20, 30, TimeUnit.DAYS);
    onlineSegments.add(segment1);
    String segment2 = "segment2";
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment2, 50, 65, TimeUnit.DAYS);
    onlineSegments.add(segment2);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    input = Set.of(segment0, segment1, segment2);
    assertEquals(segmentPruner.prune(brokerRequest1, input), input);
    assertEquals(segmentPruner.prune(brokerRequest2, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest3, input), Set.of(segment0, segment1));
    assertEquals(segmentPruner.prune(brokerRequest4, input), Set.of(segment0, segment2));
    assertEquals(segmentPruner.prune(brokerRequest5, input), Set.of(segment0, segment2));
    assertEquals(segmentPruner.prune(brokerRequest6, input), Set.of(segment0, segment2));
    assertEquals(segmentPruner.prune(brokerRequest7, input), Set.of(segment0, segment2));
    assertEquals(segmentPruner.prune(brokerRequest8, input), Set.of(segment0, segment1));
    assertEquals(segmentPruner.prune(brokerRequest9, input), Set.of()); // Query with invalid range

    // Update metadata without external view change or refreshing should have no effect
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment2, 20, 30, TimeUnit.DAYS);
    assertEquals(segmentPruner.prune(brokerRequest1, input), input);
    assertEquals(segmentPruner.prune(brokerRequest2, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest3, input), Set.of(segment0, segment1));
    assertEquals(segmentPruner.prune(brokerRequest4, input), Set.of(segment0, segment2));
    assertEquals(segmentPruner.prune(brokerRequest5, input), Set.of(segment0, segment2));
    assertEquals(segmentPruner.prune(brokerRequest6, input), Set.of(segment0, segment2));
    assertEquals(segmentPruner.prune(brokerRequest7, input), Set.of(segment0, segment2));
    assertEquals(segmentPruner.prune(brokerRequest8, input), Set.of(segment0, segment1));
    assertEquals(segmentPruner.prune(brokerRequest9, input), Set.of()); // Query with invalid range

    // Refresh the changed segment should update the segment pruner
    segmentZkMetadataFetcher.refreshSegment(segment2);
    assertEquals(segmentPruner.prune(brokerRequest1, input), input);
    assertEquals(segmentPruner.prune(brokerRequest2, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest3, input), input);
    assertEquals(segmentPruner.prune(brokerRequest4, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest5, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest6, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest7, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest8, input), input);
    assertEquals(segmentPruner.prune(brokerRequest9, input), Set.of()); // Query with invalid range
  }

  /// The interval tree is rebuilt over every segment of the table, so it must be rebuilt only when the set of segments
  /// or a segment's time range actually changes. A refresh onto the same time range (an OFFLINE segment replaced by a
  /// new build of the same range) and an assignment change that adds and removes no segment must keep the tree as is.
  @Test
  public void testTimeSegmentPrunerRebuildsOnlyOnChange() {
    BrokerRequest selectAll = CalciteSqlCompiler.compileToBrokerRequest(QUERY_1);
    BrokerRequest between20And30 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_2);

    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    DateTimeFieldSpec timeFieldSpec = new DateTimeFieldSpec(TIME_COLUMN, DataType.INT, "EPOCH|DAYS", "1:DAYS");
    TimeSegmentPruner segmentPruner = new TimeSegmentPruner(tableConfig, timeFieldSpec);

    String segment0 = "segment0";
    String segment1 = "segment1";
    Set<String> input = Set.of(segment0, segment1);
    segmentPruner.init(null, null, List.of(segment0, segment1),
        List.of(createTimeRangeZNRecord(segment0, 10, 15), createTimeRangeZNRecord(segment1, 25, 35)));
    assertEquals(segmentPruner.prune(selectAll, input), input);
    assertEquals(segmentPruner.prune(between20And30, input), Set.of(segment1));

    // Refreshing onto the same time range keeps the tree
    IntervalTree<String> intervalTree = segmentPruner.getIntervalTree();
    segmentPruner.refreshSegment(segment0, createTimeRangeZNRecord(segment0, 10, 15));
    segmentPruner.refreshSegment(segment1, createTimeRangeZNRecord(segment1, 25, 35));
    assertSame(segmentPruner.getIntervalTree(), intervalTree);
    assertEquals(segmentPruner.prune(between20And30, input), Set.of(segment1));

    // An assignment change that adds and removes no segment keeps the tree
    segmentPruner.onAssignmentChange(null, null, input, List.of(), List.of());
    assertSame(segmentPruner.getIntervalTree(), intervalTree);

    // Refreshing onto a new time range rebuilds the tree
    segmentPruner.refreshSegment(segment0, createTimeRangeZNRecord(segment0, 20, 22));
    segmentPruner.refreshSegment(segment1, createTimeRangeZNRecord(segment1, 40, 50));
    assertNotSame(segmentPruner.getIntervalTree(), intervalTree);
    assertEquals(segmentPruner.prune(between20And30, input), Set.of(segment0));

    // Adding a segment rebuilds the tree
    intervalTree = segmentPruner.getIntervalTree();
    String segment2 = "segment2";
    Set<String> inputWithSegment2 = Set.of(segment0, segment1, segment2);
    segmentPruner.onAssignmentChange(null, null, inputWithSegment2, List.of(segment2),
        List.of(createTimeRangeZNRecord(segment2, 28, 29)));
    assertNotSame(segmentPruner.getIntervalTree(), intervalTree);
    assertEquals(segmentPruner.prune(between20And30, inputWithSegment2), Set.of(segment0, segment2));

    // Removing a segment rebuilds the tree, so the removed segment is no longer selected
    intervalTree = segmentPruner.getIntervalTree();
    segmentPruner.onAssignmentChange(null, null, input, List.of(), List.of());
    assertNotSame(segmentPruner.getIntervalTree(), intervalTree);
    assertEquals(segmentPruner.prune(between20And30, inputWithSegment2), Set.of(segment0));

    // A segment whose ZK metadata went missing falls back to the full time range and is not pruned
    segmentPruner.refreshSegment(segment1, null);
    assertEquals(segmentPruner.prune(between20And30, input), Set.of(segment0, segment1));

    // Replacing a segment adds one and removes one, so the segment count stays the same, but the tree must be rebuilt
    intervalTree = segmentPruner.getIntervalTree();
    String segment3 = "segment3";
    segmentPruner.onAssignmentChange(null, null, Set.of(segment0, segment3), List.of(segment3),
        List.of(createTimeRangeZNRecord(segment3, 24, 26)));
    assertNotSame(segmentPruner.getIntervalTree(), intervalTree);
    assertEquals(segmentPruner.prune(between20And30, Set.of(segment0, segment1, segment3)), Set.of(segment0, segment3));
  }

  /// An update that throws part way (e.g. with an OutOfMemoryError while the broker is under heap pressure) can leave
  /// the interval map ahead of the tree. The next update must rebuild the tree even when it changes nothing itself,
  /// or the segments added before the failure stay missing from the tree and are dropped from the routing.
  @Test
  public void testTimeSegmentPrunerRecoversFromFailedUpdate() {
    BrokerRequest between20And30 = CalciteSqlCompiler.compileToBrokerRequest(TIME_QUERY_2);

    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    DateTimeFieldSpec timeFieldSpec = new DateTimeFieldSpec(TIME_COLUMN, DataType.INT, "EPOCH|DAYS", "1:DAYS");
    TimeSegmentPruner segmentPruner = new TimeSegmentPruner(tableConfig, timeFieldSpec);
    String segment0 = "segment0";
    segmentPruner.init(null, null, List.of(segment0), List.of(createTimeRangeZNRecord(segment0, 20, 22)));
    ZNRecord brokenZNRecord = mock(ZNRecord.class);
    when(brokenZNRecord.getLongField(anyString(), anyLong())).thenThrow(new IllegalStateException("broken"));
    String brokenSegment = "brokenSegment";

    // The update adds segment1, then fails on the broken segment before the tree is rebuilt
    String segment1 = "segment1";
    assertThrows(IllegalStateException.class,
        () -> segmentPruner.onAssignmentChange(null, null, Set.of(segment0, segment1, brokenSegment),
            List.of(segment1, brokenSegment), List.of(createTimeRangeZNRecord(segment1, 25, 26), brokenZNRecord)));
    Set<String> input = Set.of(segment0, segment1);
    assertEquals(segmentPruner.prune(between20And30, input), Set.of(segment0));

    // A refresh onto the same time range changes nothing, but must still rebuild the stale tree
    segmentPruner.refreshSegment(segment0, createTimeRangeZNRecord(segment0, 20, 22));
    assertEquals(segmentPruner.prune(between20And30, input), Set.of(segment0, segment1));

    // The same failure again, this time repaired by an assignment change that adds and removes no segment
    String segment2 = "segment2";
    assertThrows(IllegalStateException.class,
        () -> segmentPruner.onAssignmentChange(null, null, Set.of(segment0, segment1, segment2, brokenSegment),
            List.of(segment2, brokenSegment), List.of(createTimeRangeZNRecord(segment2, 27, 28), brokenZNRecord)));
    Set<String> inputWithSegment2 = Set.of(segment0, segment1, segment2);
    assertEquals(segmentPruner.prune(between20And30, inputWithSegment2), Set.of(segment0, segment1));
    segmentPruner.onAssignmentChange(null, null, inputWithSegment2, List.of(), List.of());
    assertEquals(segmentPruner.prune(between20And30, inputWithSegment2), Set.of(segment0, segment1, segment2));
  }

  @Test
  public void testTimeSegmentPrunerSimpleDateFormat() {
    BrokerRequest brokerRequest1 = CalciteSqlCompiler.compileToBrokerRequest(SDF_QUERY_1);
    BrokerRequest brokerRequest2 = CalciteSqlCompiler.compileToBrokerRequest(SDF_QUERY_2);
    BrokerRequest brokerRequest3 = CalciteSqlCompiler.compileToBrokerRequest(SDF_QUERY_3);
    BrokerRequest brokerRequest4 = CalciteSqlCompiler.compileToBrokerRequest(SDF_QUERY_4);
    BrokerRequest brokerRequest5 = CalciteSqlCompiler.compileToBrokerRequest(SDF_QUERY_5);

    // NOTE: Ideal state and external view are not used in the current implementation
    IdealState idealState = Mockito.mock(IdealState.class);
    ExternalView externalView = Mockito.mock(ExternalView.class);

    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    DateTimeFieldSpec timeFieldSpec =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.INT, "SIMPLE_DATE_FORMAT|" + SDF_PATTERN, "1:DAYS");
    TimeSegmentPruner segmentPruner = new TimeSegmentPruner(tableConfig, timeFieldSpec);
    SegmentZkMetadataFetcher segmentZkMetadataFetcher =
        new SegmentZkMetadataFetcher(REALTIME_TABLE_NAME, _propertyStore);
    segmentZkMetadataFetcher.register(segmentPruner);
    DateTimeFormatSpec timeFormatSpec = timeFieldSpec.getFormatSpec();
    Set<String> onlineSegments = new HashSet<>();
    String segment0 = "segment0";
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment0, timeFormatSpec.fromFormatToMillis("20200101"),
        timeFormatSpec.fromFormatToMillis("20200228"), TimeUnit.MILLISECONDS);
    onlineSegments.add(segment0);
    String segment1 = "segment1";
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment1, timeFormatSpec.fromFormatToMillis("20200201"),
        timeFormatSpec.fromFormatToMillis("20200530"), TimeUnit.MILLISECONDS);
    onlineSegments.add(segment1);
    String segment2 = "segment2";
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment2, timeFormatSpec.fromFormatToMillis("20200401"),
        timeFormatSpec.fromFormatToMillis("20200430"), TimeUnit.MILLISECONDS);
    onlineSegments.add(segment2);
    segmentZkMetadataFetcher.init(idealState, externalView, onlineSegments);

    Set<String> input = Set.of(segment0, segment1, segment2);
    assertEquals(segmentPruner.prune(brokerRequest1, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest2, input), Set.of(segment0, segment1));
    assertEquals(segmentPruner.prune(brokerRequest3, input), Set.of(segment1));
    assertEquals(segmentPruner.prune(brokerRequest4, input), input);
    assertEquals(segmentPruner.prune(brokerRequest5, input), Set.of());
  }

  @Test
  public void testTimeSegmentPrunerTimestampFormat() {
    BrokerRequest brokerRequest1 = CalciteSqlCompiler.compileToBrokerRequest(TIMESTAMP_QUERY_1);
    BrokerRequest brokerRequest2 = CalciteSqlCompiler.compileToBrokerRequest(TIMESTAMP_QUERY_2);
    BrokerRequest brokerRequest3 = CalciteSqlCompiler.compileToBrokerRequest(TIMESTAMP_QUERY_3);
    BrokerRequest brokerRequest4 = CalciteSqlCompiler.compileToBrokerRequest(TIMESTAMP_QUERY_4);
    BrokerRequest brokerRequest5 = CalciteSqlCompiler.compileToBrokerRequest(TIMESTAMP_QUERY_5);
    BrokerRequest brokerRequest6 = CalciteSqlCompiler.compileToBrokerRequest(TIMESTAMP_QUERY_6);

    // NOTE: Ideal state and external view are not used in the current implementation
    IdealState idealState = Mockito.mock(IdealState.class);
    ExternalView externalView = Mockito.mock(ExternalView.class);

    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    // Intentionally put EPOCH as the format which Pinot should handle
    DateTimeFieldSpec timeFieldSpec =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.TIMESTAMP, "EPOCH|MILLISECONDS", "1:DAYS");
    TimeSegmentPruner segmentPruner = new TimeSegmentPruner(tableConfig, timeFieldSpec);
    SegmentZkMetadataFetcher segmentZkMetadataFetcher =
        new SegmentZkMetadataFetcher(REALTIME_TABLE_NAME, _propertyStore);
    segmentZkMetadataFetcher.register(segmentPruner);
    DateTimeFormatSpec timeFormatSpec = timeFieldSpec.getFormatSpec();
    Set<String> onlineSegments = new HashSet<>();
    String segment0 = "segment0";
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment0,
        timeFormatSpec.fromFormatToMillis("2020-01-01 00:00:00"),
        timeFormatSpec.fromFormatToMillis("2020-02-28 00:00:00"), TimeUnit.MILLISECONDS);
    onlineSegments.add(segment0);
    String segment1 = "segment1";
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment1,
        timeFormatSpec.fromFormatToMillis("2020-02-01 00:00:00"),
        timeFormatSpec.fromFormatToMillis("2020-05-30 00:00:00"), TimeUnit.MILLISECONDS);
    onlineSegments.add(segment1);
    String segment2 = "segment2";
    setSegmentZKTimeRangeMetadata(REALTIME_TABLE_NAME, segment2,
        timeFormatSpec.fromFormatToMillis("2020-04-01 00:00:00"),
        timeFormatSpec.fromFormatToMillis("2020-04-30 00:00:00"), TimeUnit.MILLISECONDS);
    onlineSegments.add(segment2);
    segmentZkMetadataFetcher.init(idealState, externalView, onlineSegments);

    Set<String> input = Set.of(segment0, segment1, segment2);
    assertEquals(segmentPruner.prune(brokerRequest1, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest2, input), Set.of(segment0));
    assertEquals(segmentPruner.prune(brokerRequest3, input), Set.of(segment0, segment1));
    assertEquals(segmentPruner.prune(brokerRequest4, input), Set.of(segment0, segment1));
    assertEquals(segmentPruner.prune(brokerRequest5, input), input);
    assertEquals(segmentPruner.prune(brokerRequest6, input), input);
  }

  @Test(dataProvider = "unsupportedTimeFormats")
  public void testTimeSegmentPrunerUnsupportedFormat(DataType type, String format) {
    DateTimeFieldSpec field = new DateTimeFieldSpec(TIME_COLUMN, type, format, "1:DAYS");
    assertTrue(isKept(initSingleSegmentPruner(field, 1000, 2000), "timeColumn > 3000"));
  }

  @DataProvider
  public Object[][] unsupportedTimeFormats() {
    return new Object[][]{
        {DataType.STRING, "SIMPLE_DATE_FORMAT"}, {DataType.STRING, "1:DAYS:SIMPLE_DATE_FORMAT"},
        {DataType.LONG, "1:WEEKS:EPOCH"}, {DataType.INT, "SIMPLE_DATE_FORMAT"}
    };
  }

  @Test(dataProvider = "outOfOrderDates")
  public void testTimeSegmentPrunerKeepsMatchingDateText(String stored, String bound) {
    DateTimeFieldSpec days =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.STRING, "SIMPLE_DATE_FORMAT|yyyy-MM-dd", "1:DAYS");
    long time = days.getFormatSpec().fromFormatToMillis(stored);
    assertTrue(stored.compareTo(bound) > 0);
    assertTrue(time < days.getFormatSpec().fromFormatToMillis(bound));
    assertTrue(isKept(initSingleSegmentPruner(days, time, time), "timeColumn > '" + bound + "'"));
  }

  @DataProvider
  public Object[][] outOfOrderDates() {
    return new Object[][]{{"2026-01-01", "10000-01-01"}, {"2026-3-1", "2026-12-01"}};
  }

  @Test
  public void testTimeSegmentPrunerKeepsOverflowingEpoch() {
    DateTimeFieldSpec field =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.LONG, "2:MILLISECONDS:EPOCH", "1:MILLISECONDS");
    TimeSegmentPruner pruner = initSingleSegmentPruner(field, 1700000000000L, 1700000000000L);
    assertTrue(isKept(pruner, "timeColumn < 4611686018427387904"));
    assertFalse(isKept(pruner, "timeColumn < 850000000000"));
  }

  @Test
  public void testTimeSegmentPrunerKeepsOverflowingRange() {
    DateTimeFieldSpec field =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.LONG, "2:MILLISECONDS:EPOCH", "1:MILLISECONDS");
    TimeSegmentPruner pruner = initSingleSegmentPruner(field, 1700000000000L, 1700000000000L);
    BrokerRequest request =
        CalciteSqlCompiler.compileToBrokerRequest("SELECT * FROM testTable WHERE timeColumn < 'x'");
    Function function = request.getPinotQuery().getFilterExpression().getFunctionCall();
    function.setOperator("RANGE");
    function.getOperands().get(1).getLiteral().setStringValue("(*\0004611686018427387904)");
    assertEquals(pruner.prune(request, Set.of("segment")), Set.of("segment"));
  }

  @Test
  public void testTimeSegmentPrunerKeepsInteriorTextValue() {
    DateTimeFieldSpec days =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.STRING, "SIMPLE_DATE_FORMAT|yyyy-M-d", "1:DAYS");
    // October sorts between January and February in the stored text.
    TimeSegmentPruner pruner = initSingleSegmentPruner(days, days.getFormatSpec().fromFormatToMillis("2026-1-5"),
        days.getFormatSpec().fromFormatToMillis("2026-2-1"));
    assertTrue(isKept(pruner, "timeColumn = '2026-10-3'"));
    assertTrue(isKept(pruner, "timeColumn IN ('2026-10-3', '2026-11-1')"));
  }

  /// The server compares the column's stored values, so a predicate prunes only when they sort as the times they
  /// name. `dd-MM-yyyy` text sorts by day of month first, so the server matches `"31-01-2026"` for `> '15-03-2026'`,
  /// though January 31 is before March 15, and an epoch stored as text sorts `"1000"` below `"999"`.
  @Test
  public void testTimeSegmentPrunerKeepsPredicatesOverTextNotInTimeOrder() {
    DateTimeFieldSpec days = new DateTimeFieldSpec(TIME_COLUMN, DataType.STRING, "SIMPLE_DATE_FORMAT|dd-MM-yyyy",
        "1:DAYS");
    TimeSegmentPruner dayPruner = initSingleSegmentPruner(days, days.getFormatSpec().fromFormatToMillis("31-01-2026"),
        days.getFormatSpec().fromFormatToMillis("01-02-2026"));
    // The server matches "31-01-2026" or "01-02-2026" for each of these
    for (String filter : List.of("timeColumn > '15-03-2026'", "timeColumn >= '15-03-2026'",
        "timeColumn < '15-01-2026'", "timeColumn <= '15-01-2026'", "timeColumn BETWEEN '01-01-2026' AND '02-01-2026'",
        "NOT timeColumn <= '15-03-2026'", "timeColumn > '15-03-2026' AND timeColumn <> '30-03-2026'")) {
      assertTrue(isKept(dayPruner, filter), filter);
    }
    assertTrue(isKept(dayPruner, "timeColumn = '30-03-2026'"));
    assertTrue(isKept(dayPruner, "timeColumn IN ('30-03-2026', '15-01-2026')"));
    assertTrue(isKept(dayPruner, "timeColumn IN ('30-03-2026', '31-01-2026')"));

    DateTimeFieldSpec textEpoch = new DateTimeFieldSpec(TIME_COLUMN, DataType.STRING, "1:MILLISECONDS:EPOCH",
        "1:MILLISECONDS");
    TimeSegmentPruner textEpochPruner = initSingleSegmentPruner(textEpoch, 1000, 2000);
    assertTrue(isKept(textEpochPruner, "timeColumn < 999"));
    assertTrue(isKept(textEpochPruner, "timeColumn = 999"));
  }

  @Test(dataProvider = "timeOrderedPatterns")
  public void testPatternSortsAsTime(String pattern, boolean sortsAsTime) {
    assertEquals(TimeSegmentPruner.patternSortsAsTime(pattern), sortsAsTime, pattern);
  }

  @DataProvider
  public Object[][] timeOrderedPatterns() {
    return new Object[][]{
        {"yyyy-MM-dd", true}, {"yyyyMMdd", true}, {"yyyyMMddHH", true}, {"yyyy-MM-dd HH:mm:ss", true},
        {"yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", true}, {"yyyy/MM/dd HH:mm:ss.S", true}, {"yyyy-DDD", true},
        {"yyyy''MM", true},
        {"dd-MM-yyyy", false}, {"MM/dd/yyyy", false}, {"yy-MM-dd", false}, {"yyyy-MMM-dd", false},
        {"yyyy-M-d", false}, {"EEE yyyy-MM-dd", false}, {"yyyy-MM-dd hh:mm a", false}, {"yyyy-MM-dd kk", false},
        {"yyyy-MM-dd HH:mm:ssZ", false}, {"yyyy-MM-dd'", false}, {"'yyyy'", false}
    };
  }

  @Test
  public void testValuesSortAsTimesNeedsAFixedZoneForClockTimes() {
    assertFalse(TimeSegmentPruner.valuesSortAsTimes(new DateTimeFieldSpec(TIME_COLUMN, DataType.LONG,
        "SIMPLE_DATE_FORMAT|yyyyMMddHH|America/Los_Angeles", "1:HOURS")));
    assertTrue(TimeSegmentPruner.valuesSortAsTimes(new DateTimeFieldSpec(TIME_COLUMN, DataType.LONG,
        "SIMPLE_DATE_FORMAT|yyyyMMddHH|UTC", "1:HOURS")));
    assertTrue(TimeSegmentPruner.valuesSortAsTimes(new DateTimeFieldSpec(TIME_COLUMN, DataType.INT,
        "SIMPLE_DATE_FORMAT|yyyyMMdd", "1:DAYS")));
    assertFalse(TimeSegmentPruner.valuesSortAsTimes(new DateTimeFieldSpec(TIME_COLUMN, DataType.INT,
        "SIMPLE_DATE_FORMAT|ddMMyyyy", "1:DAYS")));
    assertTrue(TimeSegmentPruner.valuesSortAsTimes(new DateTimeFieldSpec(TIME_COLUMN, DataType.TIMESTAMP,
        "TIMESTAMP", "1:MILLISECONDS")));
    assertFalse(TimeSegmentPruner.valuesSortAsTimes(new DateTimeFieldSpec(TIME_COLUMN, DataType.STRING,
        "TIMESTAMP", "1:MILLISECONDS")));
  }

  /// A microsecond epoch puts a thousand values in each millisecond, and ZK records the segment's interval in
  /// milliseconds, so `timeColumn > 1700000000000000` matches values in the literal's own millisecond. An exclusive
  /// bound keeps that millisecond, and a NOT is not pruned, since the complement of a millisecond interval leaves out
  /// the values it shares with the literal.
  @Test
  public void testTimeSegmentPrunerKeepsTheMillisecondOfASubMillisecondBound() {
    DateTimeFieldSpec micros = new DateTimeFieldSpec(TIME_COLUMN, DataType.LONG, "1:MICROSECONDS:EPOCH",
        "1:MICROSECONDS");
    // The values 1700000000000001 and 1700000000000002 share one millisecond
    TimeSegmentPruner segmentPruner = initSingleSegmentPruner(micros, 1700000000000L, 1700000000000L);
    for (String filter : List.of("timeColumn > 1700000000000000", "timeColumn < 1700000000000003",
        "NOT timeColumn <= 1700000000000000", "NOT timeColumn >= 1700000000000003",
        "NOT timeColumn = 1700000000000000", "NOT timeColumn BETWEEN 1700000000000003 AND 1700000000000999")) {
      assertTrue(isKept(segmentPruner, filter), filter);
    }
    assertFalse(isKept(segmentPruner, "timeColumn > 1700000000001000"));
    assertFalse(isKept(segmentPruner, "timeColumn < 1699999999999999"));
    assertFalse(isKept(segmentPruner, "timeColumn = 1700000000001000"));

    // A millisecond epoch names one value per millisecond, so an exclusive bound still moves past it
    DateTimeFieldSpec millis = new DateTimeFieldSpec(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH",
        "1:MILLISECONDS");
    TimeSegmentPruner millisPruner = initSingleSegmentPruner(millis, 1700000000000L, 1700000000000L);
    assertFalse(isKept(millisPruner, "timeColumn > 1700000000000"));
    assertFalse(isKept(millisPruner, "timeColumn < 1700000000000"));
    assertFalse(isKept(millisPruner, "NOT timeColumn <= 1700000000000"));
    assertTrue(isKept(millisPruner, "NOT timeColumn > '9223372036854775807'"));
    assertTrue(isKept(millisPruner, "NOT timeColumn < '-9223372036854775808'"));
  }

  @Test(dataProvider = "millisecondExactness")
  public void testIsExactInMillis(DataType dataType, String format, boolean exact) {
    assertEquals(TimeSegmentPruner.isExactInMillis(new DateTimeFieldSpec(TIME_COLUMN, dataType, format, "1:DAYS")),
        exact, dataType + " " + format);
  }

  @DataProvider
  public Object[][] millisecondExactness() {
    return new Object[][]{
        {DataType.LONG, "1:MILLISECONDS:EPOCH", true}, {DataType.INT, "1:DAYS:EPOCH", true},
        {DataType.LONG, "5:MINUTES:EPOCH", true}, {DataType.LONG, "1000:MICROSECONDS:EPOCH", true},
        {DataType.LONG, "1:MICROSECONDS:EPOCH", false}, {DataType.LONG, "1500:MICROSECONDS:EPOCH", false},
        {DataType.LONG, "1:NANOSECONDS:EPOCH", false}, {DataType.BIG_DECIMAL, "1:MILLISECONDS:EPOCH", false},
        {DataType.DOUBLE, "1:MILLISECONDS:EPOCH", false}, {DataType.STRING, "1:MILLISECONDS:EPOCH", false},
        {DataType.TIMESTAMP, "TIMESTAMP", true}, {DataType.STRING, "TIMESTAMP", false},
        {DataType.STRING, "SIMPLE_DATE_FORMAT|yyyy-MM-dd", false},
        {DataType.LONG, "SIMPLE_DATE_FORMAT|yyyyMMddHHmmssSSS", true},
        {DataType.STRING, "SIMPLE_DATE_FORMAT|yyyy-MM-dd HH:mm:ss.SSSSSS", false},
        {DataType.STRING, "SIMPLE_DATE_FORMAT|yyyy-MM-dd'T'HH:mm:ssZ", false}
    };
  }

  /// Text with microseconds and a decimal epoch put many values in one millisecond, as a microsecond epoch does. The
  /// segment holds `.123001` and `.123002`, or 1700000000000.25 and 1700000000000.75, all matched by each filter.
  @Test
  public void testTimeSegmentPrunerKeepsTheMillisecondOfTextAndDecimalFractions() {
    DateTimeFieldSpec text = new DateTimeFieldSpec(TIME_COLUMN, DataType.STRING,
        "SIMPLE_DATE_FORMAT|yyyy-MM-dd HH:mm:ss.SSSSSS", "1:MILLISECONDS");
    long timeMs = text.getFormatSpec().fromFormatToMillis("2026-01-02 00:00:00.123001");
    TimeSegmentPruner textPruner = initSingleSegmentPruner(text, timeMs, timeMs);
    for (String filter : List.of("timeColumn > '2026-01-02 00:00:00.123000'",
        "timeColumn < '2026-01-02 00:00:00.123003'", "NOT timeColumn <= '2026-01-02 00:00:00.123000'",
        "NOT timeColumn = '2026-01-02 00:00:00.123000'")) {
      assertTrue(isKept(textPruner, filter), filter);
    }
    assertTrue(isKept(textPruner, "timeColumn > '2026-01-02 00:00:00.124000'"));
    assertTrue(isKept(textPruner, "timeColumn < '2026-01-02 00:00:00.122999'"));

    DateTimeFieldSpec decimal = new DateTimeFieldSpec(TIME_COLUMN, DataType.BIG_DECIMAL, "1:MILLISECONDS:EPOCH",
        "1:MILLISECONDS");
    TimeSegmentPruner decimalPruner = initSingleSegmentPruner(decimal, 1700000000000L, 1700000000000L);
    assertTrue(isKept(decimalPruner, "timeColumn > 1700000000000"));
    assertTrue(isKept(decimalPruner, "NOT timeColumn <= 1700000000000"));
    assertFalse(isKept(decimalPruner, "timeColumn > 1700000000001"));
  }

  /// `2026-3-1` parses as `yyyy-MM-dd`, but the server compares its text, and `"2026-12-01"` sorts before it. A
  /// literal the format would write differently cannot be placed among the times, so the pruner ignores its predicate.
  @Test
  public void testTimeSegmentPrunerIgnoresLiteralsNotWrittenAsFormatted() {
    DateTimeFieldSpec days =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.STRING, "SIMPLE_DATE_FORMAT|yyyy-MM-dd", "1:DAYS");
    long december = days.getFormatSpec().fromFormatToMillis("2026-12-01");
    TimeSegmentPruner dayPruner = initSingleSegmentPruner(days, december, december);
    for (String filter : List.of("timeColumn < '2026-3-1'", "timeColumn <= '2026-3-1'",
        "timeColumn BETWEEN '2026-01-01' AND '2026-3-1'", "NOT timeColumn > '2026-3-1'",
        "NOT timeColumn = '2026-12-1'", "timeColumn > '2026-01-01' AND timeColumn < '2026-3-1'")) {
      assertTrue(isKept(dayPruner, filter), filter);
    }

    // As a number, 2026121 is below 20261201
    DateTimeFieldSpec dayNumbers =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.INT, "SIMPLE_DATE_FORMAT|yyyyMMdd", "1:DAYS");
    TimeSegmentPruner numberPruner = initSingleSegmentPruner(dayNumbers, december, december);
    assertTrue(isKept(numberPruner, "timeColumn > 2026121"));
    assertFalse(isKept(numberPruner, "timeColumn < 20261130"));
  }

  /// A pruning start time can be before 1970, where a `1900-01-01` placeholder is. Ranges reach down to it, and
  /// `Long.MIN_VALUE` with `Long.MAX_VALUE` keeps a segment for every time.
  @Test
  public void testTimeSegmentPrunerKeepsPruningTimesBeforeTheEpoch() {
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    DateTimeFieldSpec days =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.INT, "SIMPLE_DATE_FORMAT|yyyyMMdd", "1:DAYS");
    long jan2 = days.getFormatSpec().fromFormatToMillis("20260102");
    String year1900 = Long.toString(days.getFormatSpec().fromFormatToMillis("19000101"));
    TimeSegmentPruner segmentPruner = new TimeSegmentPruner(tableConfig, days);
    segmentPruner.init(null, null, List.of("sentinel", "every", "plain"),
        List.of(timeRecord("sentinel", jan2, year1900, null),
            timeRecord("every", jan2, Long.toString(Long.MIN_VALUE), Long.toString(Long.MAX_VALUE)),
            timeRecord("plain", jan2, null, null)));
    Set<String> input = Set.of("sentinel", "every", "plain");
    assertEquals(pruneTime(segmentPruner, "timeColumn = 19000101", input), Set.of("sentinel", "every"));
    assertEquals(pruneTime(segmentPruner, "timeColumn < 19500101", input), Set.of("sentinel", "every"));
    assertEquals(pruneTime(segmentPruner, "NOT timeColumn >= 19500101", input), Set.of("sentinel", "every"));
    assertEquals(pruneTime(segmentPruner, "timeColumn < 18000101", input), Set.of("every"));
    assertEquals(pruneTime(segmentPruner, "timeColumn > 20260102", input), Set.of("every"));
  }

  /// Combining filters needs their intervals in time order, whatever order an IN lists its values in.
  @Test
  public void testTimeSegmentPrunerKeepsTheSegmentForAnyInOrder() {
    DateTimeFieldSpec millis =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS");
    TimeSegmentPruner segmentPruner = initSingleSegmentPruner(millis, 1000, 1000);
    for (String values : List.of("(1000, 5000)", "(5000, 1000)", "(5000, 1000, 5000)")) {
      String in = "timeColumn IN " + values;
      assertTrue(isKept(segmentPruner, in), in);
      assertTrue(isKept(segmentPruner, in + " AND (timeColumn <= 2000 OR timeColumn >= 4000)"), in);
      assertFalse(isKept(segmentPruner, in + " AND (timeColumn <= 500 OR timeColumn >= 4000)"), in);
      assertFalse(isKept(segmentPruner, "NOT " + in), in);
    }
  }

  /// An AND ignores a condition the pruner cannot place, which only widens its own intervals but would narrow a NOT's.
  @Test
  public void testTimeSegmentPrunerKeepsTheSegmentForANotOfAnIgnoredCondition() {
    DateTimeFieldSpec millis =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS");
    TimeSegmentPruner segmentPruner = initSingleSegmentPruner(millis, 1000, 1000);
    for (String filter : List.of("NOT (timeColumn = 1000 AND MOD(timeColumn, 2) = 1)",
        "NOT (MOD(timeColumn, 2) = 1 AND timeColumn = 1000)",
        "NOT (timeColumn < 500 OR (timeColumn = 1000 AND memberId = 1))",
        "NOT (timeColumn = 1000 AND NOT (timeColumn = 2000 AND memberId = 1))",
        "NOT (NOT (timeColumn = 1000 AND memberId = 1))")) {
      assertTrue(isKept(segmentPruner, filter), filter);
    }
    // Every condition is placed, or one matches no time at all, so the NOT is exact
    assertFalse(isKept(segmentPruner, "NOT (timeColumn >= 1000 AND timeColumn < 2000)"));
    assertTrue(isKept(segmentPruner, "NOT (memberId = 1 AND timeColumn BETWEEN 2000 AND 1000)"));
    // An ignored condition outside a NOT still prunes
    assertFalse(isKept(segmentPruner, "timeColumn = 2000 AND memberId = 1"));
    assertFalse(isKept(segmentPruner, "memberId = 1 AND NOT timeColumn = 1000"));
  }

  /// A time pruner over one segment whose ZK interval is `[startMs, endMs]`.
  private static TimeSegmentPruner initSingleSegmentPruner(DateTimeFieldSpec timeFieldSpec, long startMs,
      long endMs) {
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    TimeSegmentPruner segmentPruner = new TimeSegmentPruner(tableConfig, timeFieldSpec);
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata("segment");
    segmentZKMetadata.setStartTime(startMs);
    segmentZKMetadata.setEndTime(endMs);
    segmentZKMetadata.setTimeUnit(TimeUnit.MILLISECONDS);
    segmentPruner.init(null, null, List.of("segment"), List.of(segmentZKMetadata.toZNRecord()));
    return segmentPruner;
  }

  private static boolean isKept(TimeSegmentPruner segmentPruner, String filter) {
    BrokerRequest brokerRequest =
        CalciteSqlCompiler.compileToBrokerRequest("SELECT * FROM testTable WHERE " + filter);
    return segmentPruner.prune(brokerRequest, Set.of("segment")).contains("segment");
  }

  /// A segment whose reader serves 0 for a null time keeps the start time of its data and records 0 as its pruning
  /// start time, so the pruner keeps it for the times that only the null rows match.
  @Test
  public void testTimeSegmentPrunerKeepsTimesWithinThePruningTimes() {
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).setTimeColumnName(TIME_COLUMN).build();
    DateTimeFieldSpec timeFieldSpec =
        new DateTimeFieldSpec(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS");
    TimeSegmentPruner segmentPruner = new TimeSegmentPruner(tableConfig, timeFieldSpec);
    long jan2 = 1767312000000L;
    long jan3 = jan2 + TimeUnit.DAYS.toMillis(1);
    // Each segment holds one time, January 2, 2026
    List<String> segments = List.of("placeholder", "plain", "invalid", "later", "latePlaceholder", "invalidEnd",
        "earlier");
    segmentPruner.init(null, null, segments,
        List.of(timeRecord("placeholder", jan2, "0", null), timeRecord("plain", jan2, null, null),
            timeRecord("invalid", jan2, "x", null), timeRecord("later", jan2, Long.toString(jan2 + 1), null),
            timeRecord("latePlaceholder", jan2, null, Long.toString(jan3)), timeRecord("invalidEnd", jan2, null, "y"),
            timeRecord("earlier", jan2, null, Long.toString(jan2 - 1))));
    Set<String> input = Set.copyOf(segments);

    // An invalid pruning time keeps the segment for every time, and one inside the segment's times changes nothing
    Set<String> fromZero = Set.of("placeholder", "invalid", "invalidEnd");
    assertEquals(pruneTime(segmentPruner, "timeColumn = 0", input), fromZero);
    assertEquals(pruneTime(segmentPruner, "timeColumn <= 0", input), fromZero);
    assertEquals(pruneTime(segmentPruner, "timeColumn < " + jan2, input), fromZero);
    assertEquals(pruneTime(segmentPruner, "NOT timeColumn >= " + jan2, input), fromZero);
    assertEquals(pruneTime(segmentPruner, "timeColumn = " + jan2, input), input);
    Set<String> toJan3 = Set.of("latePlaceholder", "invalid", "invalidEnd");
    assertEquals(pruneTime(segmentPruner, "timeColumn > " + jan2, input), toJan3);
    assertEquals(pruneTime(segmentPruner, "timeColumn = " + jan3, input), toJan3);
    // Times past the pruning end time still prune
    assertEquals(pruneTime(segmentPruner, "timeColumn > " + jan3, input), Set.of("invalid", "invalidEnd"));

    // A refresh replaces the pruning times with the new segment's
    segmentPruner.refreshSegment("placeholder", timeRecord("placeholder", jan2, null, null));
    segmentPruner.refreshSegment("plain", timeRecord("plain", jan2, "0", Long.toString(jan3)));
    segmentPruner.refreshSegment("latePlaceholder", timeRecord("latePlaceholder", jan2, null, null));
    assertEquals(pruneTime(segmentPruner, "timeColumn = 0", input), Set.of("plain", "invalid", "invalidEnd"));
    assertEquals(pruneTime(segmentPruner, "timeColumn = " + jan3, input), Set.of("plain", "invalid", "invalidEnd"));
  }

  /// The ZK metadata of a segment that holds only `timeMs`, with the pruning start and end times in its custom map if
  /// not null.
  private static ZNRecord timeRecord(String segment, long timeMs, @Nullable String pruningStartTimeMs,
      @Nullable String pruningEndTimeMs) {
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segment);
    segmentZKMetadata.setStartTime(timeMs);
    segmentZKMetadata.setEndTime(timeMs);
    segmentZKMetadata.setTimeUnit(TimeUnit.MILLISECONDS);
    Map<String, String> customMap = new HashMap<>();
    if (pruningStartTimeMs != null) {
      customMap.put(CommonConstants.Segment.PRUNING_START_TIME_MS, pruningStartTimeMs);
    }
    if (pruningEndTimeMs != null) {
      customMap.put(CommonConstants.Segment.PRUNING_END_TIME_MS, pruningEndTimeMs);
    }
    if (!customMap.isEmpty()) {
      segmentZKMetadata.setCustomMap(customMap);
    }
    return segmentZKMetadata.toZNRecord();
  }

  private static Set<String> pruneTime(TimeSegmentPruner segmentPruner, String filter, Set<String> segments) {
    return segmentPruner.prune(CalciteSqlCompiler.compileToBrokerRequest("SELECT * FROM testTable WHERE " + filter),
        segments);
  }

  @Test
  public void testEmptySegmentPruner() {
    BrokerRequest brokerRequest1 = CalciteSqlCompiler.compileToBrokerRequest(QUERY_1);

    // NOTE: Ideal state and external view are not used in the current implementation
    IdealState idealState = Mockito.mock(IdealState.class);
    ExternalView externalView = Mockito.mock(ExternalView.class);

    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME).build();

    // Init with a list of segments
    EmptySegmentPruner segmentPruner = new EmptySegmentPruner(tableConfig);
    SegmentZkMetadataFetcher segmentZkMetadataFetcher =
        new SegmentZkMetadataFetcher(REALTIME_TABLE_NAME, _propertyStore);
    segmentZkMetadataFetcher.register(segmentPruner);
    Set<String> onlineSegments = new HashSet<>();
    String segment0 = "segment0";
    setSegmentZKTotalDocsMetadata(REALTIME_TABLE_NAME, segment0, 10);
    onlineSegments.add(segment0);
    String segment1 = "segment1";
    setSegmentZKTotalDocsMetadata(REALTIME_TABLE_NAME, segment1, 0);
    onlineSegments.add(segment1);
    segmentZkMetadataFetcher.init(idealState, externalView, onlineSegments);
    assertEquals(segmentPruner.prune(brokerRequest1, onlineSegments), Set.of(segment0));

    // Init with no segment
    segmentPruner = new EmptySegmentPruner(tableConfig);
    segmentZkMetadataFetcher = new SegmentZkMetadataFetcher(REALTIME_TABLE_NAME, _propertyStore);
    segmentZkMetadataFetcher.register(segmentPruner);
    onlineSegments.clear();
    segmentZkMetadataFetcher.init(idealState, externalView, onlineSegments);
    assertEquals(segmentPruner.prune(brokerRequest1, onlineSegments), onlineSegments);

    // Segments without metadata (not updated yet) should not be pruned
    String newSegment = "newSegment";
    onlineSegments.add(newSegment);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    assertEquals(segmentPruner.prune(brokerRequest1, onlineSegments), onlineSegments);

    // Segments without totalDocs metadata should not be pruned
    String segmentWithoutTotalDocsMetadata = "segmentWithoutTotalDocsMetadata";
    SegmentZKMetadata segmentZKMetadataWithoutTotalDocsMetadata =
        new SegmentZKMetadata(segmentWithoutTotalDocsMetadata);
    ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, REALTIME_TABLE_NAME,
        segmentZKMetadataWithoutTotalDocsMetadata);
    onlineSegments.add(segmentWithoutTotalDocsMetadata);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    assertEquals(segmentPruner.prune(brokerRequest1, onlineSegments), onlineSegments);

    // Segments with -1 totalDocs should not be pruned
    String segmentWithNegativeTotalDocsMetadata = "segmentWithNegativeTotalDocsMetadata";
    setSegmentZKTotalDocsMetadata(REALTIME_TABLE_NAME, segmentWithNegativeTotalDocsMetadata, -1);
    onlineSegments.add(segmentWithNegativeTotalDocsMetadata);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    assertEquals(segmentPruner.prune(brokerRequest1, onlineSegments), onlineSegments);

    // Prune segments with 0 total docs
    onlineSegments.clear();
    setSegmentZKTotalDocsMetadata(REALTIME_TABLE_NAME, segment0, 10);
    onlineSegments.add(segment0);
    setSegmentZKTotalDocsMetadata(REALTIME_TABLE_NAME, segment1, 0);
    onlineSegments.add(segment1);
    String segment2 = "segment2";
    setSegmentZKTotalDocsMetadata(REALTIME_TABLE_NAME, segment2, -1);
    onlineSegments.add(segment2);
    segmentZkMetadataFetcher.onAssignmentChange(idealState, externalView, onlineSegments);
    assertEquals(segmentPruner.prune(brokerRequest1, onlineSegments), Set.of(segment0, segment2));

    // Update metadata without external view change or refreshing should have no effect
    setSegmentZKTotalDocsMetadata(REALTIME_TABLE_NAME, segment2, 0);
    assertEquals(segmentPruner.prune(brokerRequest1, onlineSegments), Set.of(segment0, segment2));

    // Refresh the changed segment should update the segment pruner
    segmentZkMetadataFetcher.refreshSegment(segment2);
    assertEquals(segmentPruner.prune(brokerRequest1, onlineSegments), Set.of(segment0));
  }

  private void setSegmentZKPartitionMetadata(String tableNameWithType, String segment, String partitionFunction,
      int numPartitions, int partitionId) {
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segment);
    segmentZKMetadata.setPartitionMetadata(new SegmentPartitionMetadata(Map.of(PARTITION_COLUMN_1,
        new ColumnPartitionMetadata(partitionFunction, numPartitions, Set.of(partitionId), null))));
    ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, tableNameWithType, segmentZKMetadata);
  }

  private void setSegmentZKPartitionMetadata(String tableNameWithType, String segment,
      Map<String, ColumnPartitionMetadata> columnPartitionMap) {
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segment);
    segmentZKMetadata.setPartitionMetadata(new SegmentPartitionMetadata(columnPartitionMap));
    ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, tableNameWithType, segmentZKMetadata);
  }

  private void setSegmentZKTimeRangeMetadata(String tableNameWithType, String segment, long startTime, long endTime,
      TimeUnit unit) {
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segment);
    segmentZKMetadata.setStartTime(startTime);
    segmentZKMetadata.setEndTime(endTime);
    segmentZKMetadata.setTimeUnit(unit);
    ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, tableNameWithType, segmentZKMetadata);
  }

  private static ZNRecord createTimeRangeZNRecord(String segment, long startTime, long endTime) {
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segment);
    segmentZKMetadata.setStartTime(startTime);
    segmentZKMetadata.setEndTime(endTime);
    segmentZKMetadata.setTimeUnit(TimeUnit.DAYS);
    return segmentZKMetadata.toZNRecord();
  }

  private void setSegmentZKTotalDocsMetadata(String tableNameWithType, String segment, long totalDocs) {
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segment);
    segmentZKMetadata.setTotalDocs(totalDocs);
    ZKMetadataProvider.setSegmentZKMetadata(_propertyStore, tableNameWithType, segmentZKMetadata);
  }
}
