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
package org.apache.pinot.core.query.executor;

import java.io.File;
import java.net.URL;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.helix.HelixManager;
import org.apache.pinot.common.datatable.DataTable.MetadataKey;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.metrics.ServerTimer;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.InstanceRequest;
import org.apache.pinot.common.request.TableSegmentsInfo;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.core.data.manager.InstanceDataManager;
import org.apache.pinot.core.data.manager.LogicalTableContext;
import org.apache.pinot.core.data.manager.provider.DefaultTableDataManagerProvider;
import org.apache.pinot.core.data.manager.provider.TableDataManagerProvider;
import org.apache.pinot.core.operator.blocks.InstanceResponseBlock;
import org.apache.pinot.core.operator.blocks.results.AggregationResultsBlock;
import org.apache.pinot.core.operator.blocks.results.GroupByResultsBlock;
import org.apache.pinot.core.operator.timeseries.TimeSeriesOperatorUtils;
import org.apache.pinot.core.plan.Plan;
import org.apache.pinot.core.plan.maker.PlanMaker;
import org.apache.pinot.core.query.aggregation.function.TimeSeriesAggregationFunction;
import org.apache.pinot.core.query.request.ServerQueryRequest;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.local.customobject.ThetaSketchAccumulator;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.SegmentTestUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.utils.SegmentLocks;
import org.apache.pinot.segment.local.utils.ServerReloadJobStatusCache;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.QueryConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.FileFormat;
import org.apache.pinot.spi.env.CommonsConfigurationUtils;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.sql.parsers.CalciteSqlCompiler;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.apache.pinot.tsdb.spi.AggInfo;
import org.apache.pinot.tsdb.spi.TimeBuckets;
import org.apache.pinot.tsdb.spi.series.SimpleTimeSeriesBuilderFactory;
import org.apache.pinot.tsdb.spi.series.TimeSeries;
import org.apache.pinot.tsdb.spi.series.TimeSeriesBlock;
import org.apache.pinot.tsdb.spi.series.TimeSeriesBuilderFactoryProvider;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


public class QueryExecutorTest {
  private static final String AVRO_DATA_PATH = "data/sampleEatsData30k.avro";
  private static final String EMPTY_JSON_DATA_PATH = "data/test_empty_data.json";
  private static final String QUERY_EXECUTOR_CONFIG_PATH = "conf/query-executor.properties";
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), "QueryExecutorTest-" + UUID.randomUUID());
  private static final String RAW_TABLE_NAME = "sampleEatsData";
  private static final String OFFLINE_TABLE_NAME = TableNameBuilder.OFFLINE.tableNameWithType(RAW_TABLE_NAME);
  private static final int NUM_SEGMENTS_TO_GENERATE = 2;
  private static final int NUM_EMPTY_SEGMENTS_TO_GENERATE = 2;
  private static final ExecutorService QUERY_RUNNERS =
      QueryThreadContext.contextAwareExecutorService(Executors.newFixedThreadPool(2));
  private static final String TIME_SERIES_LANGUAGE_NAME = "QueryExecutorTest";
  private static final String TIME_SERIES_TIME_COL_NAME = "orderCreatedTimestamp";
  private static final Long TIME_SERIES_TEST_START_TIME = 1726228400L;

  private final List<ImmutableSegment> _indexSegments = new ArrayList<>(NUM_SEGMENTS_TO_GENERATE);
  private final List<String> _segmentNames = new ArrayList<>(NUM_SEGMENTS_TO_GENERATE);

  private QueryExecutor _queryExecutor;
  private InstanceDataManager _instanceDataManager;
  private TableDataManager _tableDataManager;
  private Schema _schema;

  @BeforeClass
  public void setUp()
      throws Exception {
    ServerMetrics.register(mock(ServerMetrics.class));

    // Set up the segments
    FileUtils.deleteQuietly(TEMP_DIR);
    assertTrue(TEMP_DIR.mkdirs());
    URL resourceUrl = getClass().getClassLoader().getResource(AVRO_DATA_PATH);
    Assert.assertNotNull(resourceUrl);
    File avroFile = new File(resourceUrl.getFile());
    Schema schema = SegmentTestUtils.extractSchemaFromAvroWithoutTime(avroFile);
    _schema = schema;
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
    File tableDataDir = new File(TEMP_DIR, OFFLINE_TABLE_NAME);
    int i = 0;
    for (; i < NUM_SEGMENTS_TO_GENERATE; i++) {
      SegmentGeneratorConfig config =
          SegmentTestUtils.getSegmentGeneratorConfig(avroFile, FileFormat.AVRO, tableDataDir, RAW_TABLE_NAME,
              tableConfig, schema);
      config.setSegmentNamePostfix(Integer.toString(i));
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config);
      driver.build();
      _indexSegments.add(ImmutableSegmentLoader.load(new File(tableDataDir, driver.getSegmentName()), ReadMode.mmap));
      _segmentNames.add(driver.getSegmentName());
    }
    resourceUrl = getClass().getClassLoader().getResource(EMPTY_JSON_DATA_PATH);
    Assert.assertNotNull(resourceUrl);
    File jsonFile = new File(resourceUrl.getFile());
    for (; i < NUM_SEGMENTS_TO_GENERATE + NUM_EMPTY_SEGMENTS_TO_GENERATE; i++) {
      SegmentGeneratorConfig config =
          SegmentTestUtils.getSegmentGeneratorConfig(jsonFile, FileFormat.JSON, tableDataDir, RAW_TABLE_NAME,
              tableConfig, schema);
      config.setSegmentNamePostfix(Integer.toString(i));
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config);
      driver.build();
      _indexSegments.add(ImmutableSegmentLoader.load(new File(tableDataDir, driver.getSegmentName()), ReadMode.mmap));
      _segmentNames.add(driver.getSegmentName());
    }

    // Mock the instance data manager
    InstanceDataManagerConfig instanceDataManagerConfig = mock(InstanceDataManagerConfig.class);
    when(instanceDataManagerConfig.getInstanceDataDir()).thenReturn(TEMP_DIR.getAbsolutePath());
    TableDataManagerProvider tableDataManagerProvider = new DefaultTableDataManagerProvider();
    tableDataManagerProvider.init(instanceDataManagerConfig, mock(HelixManager.class), new SegmentLocks(), null,
        mock(ServerReloadJobStatusCache.class));
    TableDataManager tableDataManager = tableDataManagerProvider.getTableDataManager(tableConfig, schema);
    tableDataManager.start();
    for (ImmutableSegment indexSegment : _indexSegments) {
      tableDataManager.addSegment(indexSegment);
    }
    InstanceDataManager instanceDataManager = mock(InstanceDataManager.class);
    when(instanceDataManager.getTableDataManager(OFFLINE_TABLE_NAME)).thenReturn(tableDataManager);
    _instanceDataManager = instanceDataManager;
    _tableDataManager = tableDataManager;

    // Set up the query executor
    resourceUrl = getClass().getClassLoader().getResource(QUERY_EXECUTOR_CONFIG_PATH);
    Assert.assertNotNull(resourceUrl);
    PropertiesConfiguration queryExecutorConfig = CommonsConfigurationUtils.fromFile(new File(resourceUrl.getFile()));
    _queryExecutor = new ServerQueryExecutorV1Impl();
    _queryExecutor.init(new PinotConfiguration(queryExecutorConfig), instanceDataManager, ServerMetrics.get());

    // Setup time series builder factory
    TimeSeriesBuilderFactoryProvider.registerSeriesBuilderFactory(TIME_SERIES_LANGUAGE_NAME,
        new SimpleTimeSeriesBuilderFactory());
  }

  @Test
  public void testCountQuery() {
    String query = "SELECT COUNT(*) FROM " + OFFLINE_TABLE_NAME;
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    instanceRequest.setSearchSegments(_segmentNames);
    InstanceResponseBlock instanceResponse = execute(instanceRequest);
    assertTrue(instanceResponse.getResultsBlock() instanceof AggregationResultsBlock);
    assertEquals(((AggregationResultsBlock) instanceResponse.getResultsBlock()).getResults().get(0), 60000L);
  }

  @Test
  public void testSumQuery() {
    String query = "SELECT SUM(orderItemCount) FROM " + OFFLINE_TABLE_NAME;
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    instanceRequest.setSearchSegments(_segmentNames);
    InstanceResponseBlock instanceResponse = execute(instanceRequest);
    assertTrue(instanceResponse.getResultsBlock() instanceof AggregationResultsBlock);
    assertEquals(((AggregationResultsBlock) instanceResponse.getResultsBlock()).getResults().get(0), 120306.0);
  }

  @Test
  public void testMaxQuery() {
    String query = "SELECT MAX(orderAmount) FROM " + OFFLINE_TABLE_NAME;
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    instanceRequest.setSearchSegments(_segmentNames);
    InstanceResponseBlock instanceResponse = execute(instanceRequest);
    assertTrue(instanceResponse.getResultsBlock() instanceof AggregationResultsBlock);
    assertEquals(((AggregationResultsBlock) instanceResponse.getResultsBlock()).getResults().get(0), 999.0);
  }

  @Test
  public void testMinQuery() {
    String query = "SELECT MIN(orderAmount) FROM " + OFFLINE_TABLE_NAME;
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    instanceRequest.setSearchSegments(_segmentNames);
    InstanceResponseBlock instanceResponse = execute(instanceRequest);
    assertTrue(instanceResponse.getResultsBlock() instanceof AggregationResultsBlock);
    assertEquals(((AggregationResultsBlock) instanceResponse.getResultsBlock()).getResults().get(0), 0.0);
  }

  /// A server sets up a table when it adds the first segment of it. Until then it has no optional segment of the table
  /// to query, and a segment it must have is missing along with the table.
  @Test
  public void testTableNotOnServer() {
    String query = "SELECT COUNT(*) FROM otherTable_OFFLINE";
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    instanceRequest.setSearchSegments(List.of());
    instanceRequest.setOptionalSegments(List.of("newSegment"));
    InstanceResponseBlock instanceResponse = execute(instanceRequest);
    assertTrue(instanceResponse.getExceptions().isEmpty(), instanceResponse.getExceptions().toString());
    assertTrue(instanceResponse.getResultsBlock() instanceof AggregationResultsBlock);
    assertEquals(((AggregationResultsBlock) instanceResponse.getResultsBlock()).getResults().get(0), 0L);
    assertEquals(instanceResponse.getResponseMetadata().get(MetadataKey.NUM_SEGMENTS_QUERIED.getName()), "0");

    String error = executeExpectingFailure(query, null);
    assertTrue(error.contains("Failed to find table: otherTable_OFFLINE"), error);
  }

  /// A logical table leaves out a physical table the server has not set up when all the segments of that table are
  /// optional, and fails the query when one of them is a segment the server must have.
  @Test
  public void testLogicalTableWithPhysicalTableNotOnServer() {
    String query = "SELECT COUNT(*) FROM logicalTable_OFFLINE";
    Object numRows = aggregate("SELECT COUNT(*) FROM " + OFFLINE_TABLE_NAME, null);
    TableSegmentsInfo tableOnServer = newTableSegmentsInfo(OFFLINE_TABLE_NAME, _segmentNames, null);
    TableSegmentsInfo tableNotOnServer = newTableSegmentsInfo("otherTable_OFFLINE", List.of(), List.of("newSegment"));
    assertEquals(aggregate(newLogicalTableRequest(query, tableOnServer, tableNotOnServer)), numRows);
    assertEquals(aggregate(newLogicalTableRequest(query, tableNotOnServer)), 0L);

    tableNotOnServer.setSegments(List.of("segment"));
    String error = executeExpectingFailure(newLogicalTableRequest(query, tableNotOnServer));
    assertTrue(error.contains("Failed to find table: otherTable_OFFLINE"), error);
  }

  @Test
  public void testLogicalTableAggregationsApplyRowFilters() {
    TableSegmentsInfo backingTable = newTableSegmentsInfo(OFFLINE_TABLE_NAME, _segmentNames, null);
    Map<String, String> policies = Map.of(RlsUtils.LOGICAL_TABLE_RLS_FILTER_KEY, "orderAmount >= 100",
        RlsUtils.buildRlsFilterKey(OFFLINE_TABLE_NAME), "orderAmount < 900");
    // The fixture loads two copies of the same input data.
    Map<String, Number> expected = Map.of("COUNT(*)", 47430L, "MIN(orderAmount)", 100.0,
        "MAX(orderAmount)", 899.0, "COUNT(*) FILTER (WHERE orderAmount >= 700)", 11430L);
    for (Map.Entry<String, Number> aggregation : expected.entrySet()) {
      InstanceRequest request = newLogicalTableRequest("SELECT " + aggregation.getKey() + " FROM logicalTable_OFFLINE",
          backingTable);
      request.getQuery().getPinotQuery().setQueryOptions(new HashMap<>(policies));
      assertEquals(aggregate(request), aggregation.getValue(), aggregation.getKey());
    }
  }

  private static TableSegmentsInfo newTableSegmentsInfo(String tableNameWithType, List<String> segments,
      @Nullable List<String> optionalSegments) {
    TableSegmentsInfo tableSegmentsInfo = new TableSegmentsInfo();
    tableSegmentsInfo.setTableName(tableNameWithType);
    tableSegmentsInfo.setSegments(segments);
    tableSegmentsInfo.setOptionalSegments(optionalSegments);
    return tableSegmentsInfo;
  }

  private static InstanceRequest newLogicalTableRequest(String query, TableSegmentsInfo... tableSegmentsInfos) {
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    instanceRequest.setTableSegmentsInfoList(List.of(tableSegmentsInfos));
    return instanceRequest;
  }

  /// The broker rejects IN_PARTITIONED_SUBQUERY for a principal with row filters. A server behind an older broker,
  /// which stamps the row filters in the query options but lets the function through, fails the query instead: the
  /// subquery reaches it as a string literal the filters do not cover, so it would build its ID_SET from every row.
  @Test
  public void testInPartitionedSubqueryRejectedUnderRowFilters() {
    String query = "SELECT COUNT(*) FROM " + OFFLINE_TABLE_NAME + " WHERE IN_PARTITIONED_SUBQUERY(orderItemCount, "
        + "'SELECT ID_SET(orderItemCount) FROM " + OFFLINE_TABLE_NAME + "') = 1";
    // Without row filters the function resolves as it always has: every row's value is in the ID_SET
    long numRows = (Long) aggregate("SELECT COUNT(*) FROM " + OFFLINE_TABLE_NAME, null);
    assertEquals(aggregate(query, null), numRows);

    // With row filters stamped for any table the query fails before the subquery runs
    for (String table : new String[]{RAW_TABLE_NAME, "otherTable"}) {
      Map<String, String> queryOptions = Map.of(RlsUtils.buildRlsFilterKey(table), "orderItemCount > 0");
      String error = executeExpectingFailure(query, queryOptions);
      assertTrue(error.contains("not allowed when row-level security filters apply"), error);
    }
  }

  private Object aggregate(String query, @Nullable Map<String, String> queryOptions) {
    return aggregate(newInstanceRequest(query, queryOptions));
  }

  private Object aggregate(InstanceRequest instanceRequest) {
    InstanceResponseBlock instanceResponse = execute(instanceRequest);
    assertTrue(instanceResponse.getExceptions().isEmpty(), instanceResponse.getExceptions().toString());
    assertTrue(instanceResponse.getResultsBlock() instanceof AggregationResultsBlock);
    return ((AggregationResultsBlock) instanceResponse.getResultsBlock()).getResults().get(0);
  }

  /// Runs the query and returns the text of the exceptions it fails with.
  private String executeExpectingFailure(String query, @Nullable Map<String, String> queryOptions) {
    return executeExpectingFailure(newInstanceRequest(query, queryOptions));
  }

  /// Runs the request and returns the text of the exceptions it fails with.
  private String executeExpectingFailure(InstanceRequest instanceRequest) {
    InstanceResponseBlock instanceResponse = execute(instanceRequest);
    assertFalse(instanceResponse.getExceptions().isEmpty(), "Expected the query to fail");
    return String.join("\n", instanceResponse.getExceptions().values());
  }

  private InstanceRequest newInstanceRequest(String query, @Nullable Map<String, String> queryOptions) {
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    if (queryOptions != null) {
      instanceRequest.getQuery().getPinotQuery().setQueryOptions(new HashMap<>(queryOptions));
    }
    instanceRequest.setSearchSegments(_segmentNames);
    return instanceRequest;
  }

  @Test
  public void testNoRemoteAccessStatsWithoutRemoteAccesses() {
    String query = "SELECT COUNT(*) FROM " + OFFLINE_TABLE_NAME;
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    instanceRequest.setSearchSegments(_segmentNames);
    Map<String, String> responseMetadata = execute(instanceRequest).getResponseMetadata();
    assertFalse(responseMetadata.containsKey(MetadataKey.NUM_REMOTE_ACCESSES.getName()));
    assertFalse(responseMetadata.containsKey(MetadataKey.REMOTE_ACCESS_BYTES.getName()));
    assertFalse(responseMetadata.containsKey(MetadataKey.NUM_DIRECT_REMOTE_ACCESSES.getName()));
    assertFalse(responseMetadata.containsKey(MetadataKey.DIRECT_REMOTE_ACCESS_BYTES.getName()));
  }

  /// The server parses the expression overrides for the RLS filter once per table config, not once per query. A
  /// refreshed table config is a new object, so it gets its own overrides.
  @Test
  public void testRowFilterExpressionOverrideMapIsCachedPerTableConfig() {
    TableConfig noOverrides = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
    assertNull(ServerQueryExecutorV1Impl.getRowFilterExpressionOverrideMap(noOverrides));

    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setQueryConfig(new QueryConfig(null, null, null, Map.of("lower(rawTenant)", "tenantLower"), null, null))
        .build();
    Map<Expression, Expression> expressionOverrideMap =
        ServerQueryExecutorV1Impl.getRowFilterExpressionOverrideMap(tableConfig);
    assertEquals(expressionOverrideMap, Map.of(CalciteSqlParser.compileToExpression("lower(rawTenant)"),
        CalciteSqlParser.compileToExpression("tenantLower")));
    assertSame(ServerQueryExecutorV1Impl.getRowFilterExpressionOverrideMap(tableConfig), expressionOverrideMap);
    assertThrows(UnsupportedOperationException.class, () -> expressionOverrideMap.clear());

    // The cache compares table configs by identity: an equal but refreshed config gets its own entry
    TableConfig equalTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setQueryConfig(new QueryConfig(null, null, null, Map.of("lower(rawTenant)", "tenantLower"), null, null))
        .build();
    assertEquals(equalTableConfig, tableConfig);
    Map<Expression, Expression> equalExpressionOverrideMap =
        ServerQueryExecutorV1Impl.getRowFilterExpressionOverrideMap(equalTableConfig);
    assertNotSame(equalExpressionOverrideMap, expressionOverrideMap);
    assertEquals(equalExpressionOverrideMap, expressionOverrideMap);

    TableConfig refreshedTableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setQueryConfig(new QueryConfig(null, null, null, Map.of("lower(rawTenant)", "tenantLower2"), null, null))
        .build();
    Map<Expression, Expression> refreshedExpressionOverrideMap =
        ServerQueryExecutorV1Impl.getRowFilterExpressionOverrideMap(refreshedTableConfig);
    assertNotSame(refreshedExpressionOverrideMap, expressionOverrideMap);
    assertEquals(refreshedExpressionOverrideMap, Map.of(CalciteSqlParser.compileToExpression("lower(rawTenant)"),
        CalciteSqlParser.compileToExpression("tenantLower2")));
  }

  /// Under row-level security, the server leaves out of the response the stats that show the layout of the whole
  /// table, and keeps them for its own log and metrics. It also records the time spent on the RLS filter.
  @Test
  public void testRowLevelSecurityHidesTableLayoutStats() {
    String query = "SELECT COUNT(*) FROM " + OFFLINE_TABLE_NAME + " WHERE orderAmount > 0";
    List<String> tableLayoutKeys = List.of(MetadataKey.TOTAL_DOCS.getName(),
        MetadataKey.NUM_SEGMENTS_QUERIED.getName(), MetadataKey.NUM_SEGMENTS_PROCESSED.getName(),
        MetadataKey.NUM_SEGMENTS_MATCHED.getName());

    InstanceRequest adminRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    adminRequest.setSearchSegments(_segmentNames);
    InstanceResponseBlock adminResponse = execute(adminRequest);
    for (String key : tableLayoutKeys) {
      assertTrue(adminResponse.getResponseMetadata().containsKey(key), key);
    }

    BrokerRequest brokerRequest = CalciteSqlCompiler.compileToBrokerRequest(query);
    brokerRequest.getPinotQuery()
        .setQueryOptions(new HashMap<>(Map.of(RlsUtils.buildRlsFilterKey(RAW_TABLE_NAME), "orderItemCount > 2")));
    InstanceRequest userRequest = new InstanceRequest(1L, brokerRequest);
    userRequest.setSearchSegments(_segmentNames);
    InstanceResponseBlock userResponse = execute(userRequest);

    assertTrue(userResponse.getExceptions().isEmpty(), userResponse.getExceptions().toString());
    long userCount = (Long) ((AggregationResultsBlock) userResponse.getResultsBlock()).getResults().get(0);
    long adminCount = (Long) ((AggregationResultsBlock) adminResponse.getResultsBlock()).getResults().get(0);
    assertTrue(userCount > 0 && userCount < adminCount, userCount + " vs " + adminCount);
    for (String key : tableLayoutKeys) {
      assertFalse(userResponse.getResponseMetadata().containsKey(key), key + " must be hidden");
      assertEquals(userResponse.getServerMetadata().get(key), adminResponse.getResponseMetadata().get(key), key);
    }
    // The stats of the tenant rows stay in the response
    assertTrue(userResponse.getResponseMetadata().containsKey(MetadataKey.NUM_DOCS_SCANNED.getName()));
    // The RLS filter scans every document. The server query log and metrics count these entries, the response does not.
    String entriesKey = MetadataKey.NUM_ENTRIES_SCANNED_IN_FILTER.getName();
    long responseEntries = Long.parseLong(userResponse.getResponseMetadata().get(entriesKey));
    long serverEntries = Long.parseLong(userResponse.getServerMetadata().get(entriesKey));
    assertEquals(serverEntries - responseEntries,
        Long.parseLong(adminResponse.getResponseMetadata().get(MetadataKey.TOTAL_DOCS.getName())));
    verify(ServerMetrics.get(), atLeastOnce()).addTimedTableValue(eq(OFFLINE_TABLE_NAME),
        eq(ServerTimer.RLS_FILTER_TIME_MS), anyLong(), eq(TimeUnit.NANOSECONDS));
  }

  /// The remote accesses reported while the plan executes, from the query thread and the ones it spawns, are reported
  /// in the response metadata, with the direct ones counted in the totals and reported on their own.
  @Test
  public void testRemoteAccessStatsReportedForTheExecution()
      throws Exception {
    String query = "SELECT COUNT(*) FROM " + OFFLINE_TABLE_NAME;
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    instanceRequest.setSearchSegments(_segmentNames);
    ServerQueryRequest queryRequest =
        new ServerQueryRequest(instanceRequest, ServerMetrics.get(), System.currentTimeMillis());
    Plan plan = mock(Plan.class);
    when(plan.execute()).thenAnswer(_ -> {
      QueryThreadContext.addRemoteAccesses(1, 10);
      QUERY_RUNNERS.submit(() -> QueryThreadContext.addDirectRemoteAccesses(2, 20)).get();
      return new InstanceResponseBlock();
    });
    PlanMaker planMaker = mock(PlanMaker.class);
    when(planMaker.makeInstancePlan(any(), any(), any())).thenReturn(plan);
    try (QueryThreadContext ignore = QueryThreadContext.openForSseTest()) {
      Map<String, String> responseMetadata =
          _queryExecutor.execute(queryRequest, QUERY_RUNNERS, null, planMaker).getResponseMetadata();
      assertEquals(responseMetadata.get(MetadataKey.NUM_REMOTE_ACCESSES.getName()), "3");
      assertEquals(responseMetadata.get(MetadataKey.REMOTE_ACCESS_BYTES.getName()), "30");
      assertEquals(responseMetadata.get(MetadataKey.NUM_DIRECT_REMOTE_ACCESSES.getName()), "2");
      assertEquals(responseMetadata.get(MetadataKey.DIRECT_REMOTE_ACCESS_BYTES.getName()), "20");
    }
  }

  /// Executions spawned from one thread context, like the two of a hybrid table, each report their own remote
  /// accesses.
  @Test
  public void testExecutionsSpawnedFromOneThreadContextReportTheirOwnRemoteAccesses()
      throws Exception {
    String query = "SELECT COUNT(*) FROM " + OFFLINE_TABLE_NAME;
    InstanceRequest instanceRequest = new InstanceRequest(0L, CalciteSqlCompiler.compileToBrokerRequest(query));
    instanceRequest.setSearchSegments(_segmentNames);
    Plan plan = mock(Plan.class);
    when(plan.execute()).thenAnswer(_ -> {
      QueryThreadContext.addRemoteAccesses(1, 10);
      return new InstanceResponseBlock();
    });
    PlanMaker planMaker = mock(PlanMaker.class);
    when(planMaker.makeInstancePlan(any(), any(), any())).thenReturn(plan);
    ExecutorService executor = QueryThreadContext.contextAwareExecutorService(Executors.newFixedThreadPool(2));
    try (QueryThreadContext ignore = QueryThreadContext.openForSseTest()) {
      List<Future<Map<String, String>>> futures = new ArrayList<>();
      for (int i = 0; i < 2; i++) {
        futures.add(executor.submit(() -> {
          ServerQueryRequest queryRequest =
              new ServerQueryRequest(instanceRequest, ServerMetrics.get(), System.currentTimeMillis());
          return _queryExecutor.execute(queryRequest, QUERY_RUNNERS, null, planMaker).getResponseMetadata();
        }));
      }
      for (Future<Map<String, String>> future : futures) {
        Map<String, String> responseMetadata = future.get();
        assertEquals(responseMetadata.get(MetadataKey.NUM_REMOTE_ACCESSES.getName()), "1");
        assertEquals(responseMetadata.get(MetadataKey.REMOTE_ACCESS_BYTES.getName()), "10");
        // Reported only when a direct remote access happened
        assertFalse(responseMetadata.containsKey(MetadataKey.NUM_DIRECT_REMOTE_ACCESSES.getName()));
        assertFalse(responseMetadata.containsKey(MetadataKey.DIRECT_REMOTE_ACCESS_BYTES.getName()));
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testTimeSeriesSumQuery() {
    TimeBuckets timeBuckets = TimeBuckets.ofSeconds(TIME_SERIES_TEST_START_TIME, Duration.ofHours(2), 2);
    QueryContext queryContext =
        getQueryContextForTimeSeries("orderAmount", timeBuckets, 0L, new AggInfo("SUM", false, Map.of()),
            List.of());
    ServerQueryRequest queryRequest =
        new ServerQueryRequest(queryContext, _segmentNames, new HashMap<>(), ServerMetrics.get());
    InstanceResponseBlock instanceResponse = execute(queryRequest);
    assertTrue(instanceResponse.getResultsBlock() instanceof AggregationResultsBlock);
    TimeSeriesBlock timeSeriesBlock = TimeSeriesOperatorUtils.buildTimeSeriesBlock(timeBuckets,
        (AggregationResultsBlock) instanceResponse.getResultsBlock(), instanceResponse.getResponseMetadata());
    assertEquals(timeSeriesBlock.getSeriesMap().size(), 1);
    assertNull(timeSeriesBlock.getSeriesMap().values().iterator().next().get(0).getDoubleValues()[0]);
    assertEquals(timeSeriesBlock.getSeriesMap().values().iterator().next().get(0).getDoubleValues()[1], 29885544.0);
  }

  @Test
  public void testTimeSeriesMaxQuery() {
    TimeBuckets timeBuckets = TimeBuckets.ofSeconds(TIME_SERIES_TEST_START_TIME, Duration.ofMinutes(1), 100);
    QueryContext queryContext = getQueryContextForTimeSeries("orderItemCount", timeBuckets, 0L,
        new AggInfo("MAX", false, Map.of()), List.of("cityName"));
    ServerQueryRequest queryRequest =
        new ServerQueryRequest(queryContext, _segmentNames, new HashMap<>(), ServerMetrics.get());
    InstanceResponseBlock instanceResponse = execute(queryRequest);
    assertTrue(instanceResponse.getResultsBlock() instanceof GroupByResultsBlock);
    GroupByResultsBlock resultsBlock = (GroupByResultsBlock) instanceResponse.getResultsBlock();
    TimeSeriesBlock timeSeriesBlock = TimeSeriesOperatorUtils.buildTimeSeriesBlock(timeBuckets, resultsBlock,
        instanceResponse.getResponseMetadata());
    assertEquals(5, timeSeriesBlock.getSeriesMap().size());
    // For any city, say "New York", the max order item count should be 4
    boolean foundNewYork = false;
    for (var listOfTimeSeries : timeSeriesBlock.getSeriesMap().values()) {
      assertEquals(listOfTimeSeries.size(), 1);
      TimeSeries timeSeries = listOfTimeSeries.get(0);
      if (timeSeries.getTagValues()[0].equals("New York")) {
        assertFalse(foundNewYork, "Found multiple time-series for New York");
        foundNewYork = true;
        Optional<Double> maxValue =
            Arrays.stream(timeSeries.getDoubleValues()).filter(Objects::nonNull).max(Comparator.naturalOrder());
        assertTrue(maxValue.isPresent());
        assertEquals(maxValue.get().longValue(), 4L);
      }
    }
    assertTrue(foundNewYork, "Did not find the expected time-series");
  }

  @Test
  public void testTimeSeriesMinQuery() {
    TimeBuckets timeBuckets = TimeBuckets.ofSeconds(TIME_SERIES_TEST_START_TIME, Duration.ofMinutes(1), 100);
    QueryContext queryContext = getQueryContextForTimeSeries("orderItemCount", timeBuckets, 0L,
        new AggInfo("MIN", false, Map.of()), List.of("cityName"));
    ServerQueryRequest queryRequest =
        new ServerQueryRequest(queryContext, _segmentNames, new HashMap<>(), ServerMetrics.get());
    InstanceResponseBlock instanceResponse = execute(queryRequest);
    assertTrue(instanceResponse.getResultsBlock() instanceof GroupByResultsBlock);
    TimeSeriesBlock timeSeriesBlock = TimeSeriesOperatorUtils.buildTimeSeriesBlock(timeBuckets,
        (GroupByResultsBlock) instanceResponse.getResultsBlock(), instanceResponse.getResponseMetadata());
    assertEquals(5, timeSeriesBlock.getSeriesMap().size());
    // For any city, say "Chicago", the min order item count should be 0
    boolean foundChicago = false;
    for (var listOfTimeSeries : timeSeriesBlock.getSeriesMap().values()) {
      assertEquals(listOfTimeSeries.size(), 1);
      TimeSeries timeSeries = listOfTimeSeries.get(0);
      if (timeSeries.getTagValues()[0].equals("Chicago")) {
        assertFalse(foundChicago, "Found multiple time-series for Chicago");
        foundChicago = true;
        Optional<Double> minValue =
            Arrays.stream(timeSeries.getDoubleValues()).filter(Objects::nonNull).min(Comparator.naturalOrder());
        assertTrue(minValue.isPresent());
        assertEquals(minValue.get().longValue(), 0L);
      }
    }
    assertTrue(foundChicago, "Did not find the expected time-series");
  }

  @DataProvider
  public Object[][] groovyTextFilters() {
    String scripted = groovyCall("GROOVY") + " = 42";
    return new Object[][]{
        {"DISTINCT_COUNT_THETA_SKETCH", scripted},
        {"DISTINCT_COUNT_RAW_THETA_SKETCH", scripted},
        {"DISTINCT_COUNT_THETA_SKETCH", groovyCall("gr_oovy") + " = 42"},
        {"DISTINCT_COUNT_THETA_SKETCH", "orderItemCount >= 0 AND NOT (CAST(" + groovyCall("GROOVY") + " AS INT) = 1)"}
    };
  }

  @Test(dataProvider = "groovyTextFilters")
  public void testGroovyInThetaSketchTextFilterNeedsTableOptIn(String function, String textFilter) {
    String query = thetaSketchQuery(function, textFilter, OFFLINE_TABLE_NAME);
    try {
      for (Boolean disableGroovy : new Boolean[]{null, true}) {
        setDisableGroovy(disableGroovy);
        assertGroovyTextFilterRefused(execute(query), OFFLINE_TABLE_NAME);
      }

      setDisableGroovy(false);
      InstanceResponseBlock allowed = execute(query);
      assertEquals(allowed.getExceptions(), Map.of());
      InstanceResponseBlock unscripted =
          execute(thetaSketchQuery(function, "orderItemCount >= 0", OFFLINE_TABLE_NAME));
      assertTrue(thetaEstimate(allowed) > 0);
      assertEquals(thetaEstimate(allowed), thetaEstimate(unscripted));
    } finally {
      setDisableGroovy(null);
    }
  }

  @Test
  public void testGroovyInFilteredThetaSketchNeedsTableOptIn() {
    String aggregation = thetaSketchCall("DISTINCT_COUNT_THETA_SKETCH", groovyCall("GROOVY") + " = 42");
    assertGroovyTextFilterRefused(execute(
        "SELECT COUNT(*), " + aggregation + " FILTER (WHERE orderItemCount > 0) FROM " + OFFLINE_TABLE_NAME),
        OFFLINE_TABLE_NAME);
  }

  @Test
  public void testGroovyInBothSketchColumnAndTextFilterNeedsTableOptIn() {
    String groovy = groovyCall("GROOVY");
    assertGroovyTextFilterRefused(execute("SELECT DISTINCT_COUNT_THETA_SKETCH(" + groovy + ", '', '"
        + groovy.replace("'", "''") + " = 42', '$1') FROM " + OFFLINE_TABLE_NAME), OFFLINE_TABLE_NAME);
  }

  @Test
  public void testGroovyInOneOfSeveralTextFilters() {
    String unmatched = groovyCall("GROOVY").replace("'", "''") + " = 41";
    String query = "SELECT DISTINCT_COUNT_THETA_SKETCH(orderAmount, '', '" + unmatched
        + "', 'orderItemCount >= 0', 'SET_INTERSECT($1, $2)') FROM " + OFFLINE_TABLE_NAME;
    assertGroovyTextFilterRefused(execute(query), OFFLINE_TABLE_NAME);
    setDisableGroovy(false);
    try {
      InstanceResponseBlock allowed = execute(query);
      assertEquals(allowed.getExceptions(), Map.of());
      assertEquals(thetaEstimate(allowed, 1), 0.0);
      assertTrue(thetaEstimate(allowed, 2) > 0);
    } finally {
      setDisableGroovy(null);
    }
  }

  /// A server that has not set up the table has no table config to read and no segment to query.
  @Test
  public void testGroovyTextFilterOnTableNotOnServer() {
    InstanceRequest instanceRequest = newInstanceRequest(
        thetaSketchQuery("DISTINCT_COUNT_THETA_SKETCH", groovyCall("GROOVY") + " = 42", "otherTable_OFFLINE"), null);
    instanceRequest.setSearchSegments(List.of());
    instanceRequest.setOptionalSegments(List.of("newSegment"));
    InstanceResponseBlock response = execute(instanceRequest);
    assertEquals(response.getExceptions(), Map.of());
    assertEquals(thetaEstimate(response), 0.0);
  }

  @Test
  public void testTextFilterCheckLeavesOtherQueriesAlone() {
    // The broker applies the setting to Groovy elsewhere in the query.
    InstanceResponseBlock visibleGroovy =
        execute("SELECT SUM(" + groovyCall("GROOVY") + ") FROM " + OFFLINE_TABLE_NAME + " WHERE orderItemCount > 0");
    assertEquals(visibleGroovy.getExceptions(), Map.of());
    InstanceResponseBlock groovyColumn = execute("SELECT DISTINCT_COUNT_THETA_SKETCH(" + groovyCall("GROOVY")
        + ", '', 'orderItemCount > 0', '$1') FROM " + OFFLINE_TABLE_NAME);
    assertEquals(groovyColumn.getExceptions(), Map.of());

    InstanceResponseBlock plainFilter =
        execute(thetaSketchQuery("DISTINCT_COUNT_THETA_SKETCH", "orderItemCount > 0", OFFLINE_TABLE_NAME));
    assertEquals(plainFilter.getExceptions(), Map.of());
    assertTrue(thetaEstimate(plainFilter) > 0);
  }

  @Test
  public void testLogicalTableConfigDecidesOnGroovyTextFilter() {
    String logicalTableName = "logicalEatsData";
    // The broker sends the logical table with the type suffix of the segments it routes.
    String query = thetaSketchQuery("DISTINCT_COUNT_THETA_SKETCH", groovyCall("GROOVY") + " = 42",
        TableNameBuilder.OFFLINE.tableNameWithType(logicalTableName));
    try {
      // The backing table's setting does not apply to the logical table.
      setDisableGroovy(false);
      for (Boolean disableGroovy : new Boolean[]{null, true}) {
        setLogicalTableDisableGroovy(logicalTableName, disableGroovy);
        assertGroovyTextFilterRefused(executeOnLogicalTable(query), logicalTableName);
      }
      when(_instanceDataManager.getLogicalTableContext(logicalTableName)).thenReturn(null);
      assertGroovyTextFilterRefused(executeOnLogicalTable(query), logicalTableName);

      setDisableGroovy(null);
      setLogicalTableDisableGroovy(logicalTableName, false);
      InstanceResponseBlock allowed = executeOnLogicalTable(query);
      assertEquals(allowed.getExceptions(), Map.of());
      assertTrue(thetaEstimate(allowed) > 0);
    } finally {
      setDisableGroovy(null);
    }
  }

  private static String groovyCall(String functionName) {
    return functionName + "('{\"returnType\":\"INT\",\"isSingleValue\":true}', '6 * 7')";
  }

  private static String thetaSketchCall(String function, String textFilter) {
    return function + "(orderAmount, '', '" + textFilter.replace("'", "''") + "', '$1')";
  }

  private static String thetaSketchQuery(String function, String textFilter, String tableName) {
    return "SELECT " + thetaSketchCall(function, textFilter) + " FROM " + tableName;
  }

  private static double thetaEstimate(InstanceResponseBlock response) {
    return thetaEstimate(response, 1);
  }

  private static double thetaEstimate(InstanceResponseBlock response, int textFilter) {
    List<?> accumulators = (List<?>) ((AggregationResultsBlock) response.getResultsBlock()).getResults().get(0);
    return ((ThetaSketchAccumulator) accumulators.get(textFilter)).getResult().getEstimate();
  }

  private static void assertGroovyTextFilterRefused(InstanceResponseBlock response, String tableName) {
    assertNull(response.getResultsBlock());
    Map<Integer, String> exceptions = response.getExceptions();
    assertEquals(exceptions.keySet(), Set.of(QueryErrorCode.QUERY_VALIDATION.getId()));
    String message = exceptions.get(QueryErrorCode.QUERY_VALIDATION.getId());
    for (String part : List.of("Groovy", tableName, "disableGroovy")) {
      assertTrue(message.contains(part), message);
    }
  }

  private static QueryConfig queryConfig(@Nullable Boolean disableGroovy) {
    return new QueryConfig(null, disableGroovy, null, null, null, null);
  }

  private void setDisableGroovy(@Nullable Boolean disableGroovy) {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
    tableConfig.setQueryConfig(queryConfig(disableGroovy));
    _tableDataManager.updateCachedTableConfigAndSchema(tableConfig, _schema);
  }

  private void setLogicalTableDisableGroovy(String logicalTableName, @Nullable Boolean disableGroovy) {
    LogicalTableConfig logicalTableConfig = new LogicalTableConfig();
    logicalTableConfig.setTableName(logicalTableName);
    logicalTableConfig.setQueryConfig(queryConfig(disableGroovy));
    when(_instanceDataManager.getLogicalTableContext(logicalTableName)).thenReturn(
        new LogicalTableContext(logicalTableConfig, _schema, null, null));
  }

  private InstanceResponseBlock execute(String query) {
    return execute(newInstanceRequest(query, null));
  }

  private InstanceResponseBlock executeOnLogicalTable(String query) {
    return execute(newLogicalTableRequest(query, newTableSegmentsInfo(OFFLINE_TABLE_NAME, _segmentNames, null)));
  }

  @AfterClass
  public void tearDown() {
    for (IndexSegment segment : _indexSegments) {
      segment.destroy();
    }
    FileUtils.deleteQuietly(TEMP_DIR);
  }

  private InstanceResponseBlock execute(InstanceRequest instanceRequest) {
    return execute(new ServerQueryRequest(instanceRequest, ServerMetrics.get(), System.currentTimeMillis()));
  }

  private InstanceResponseBlock execute(ServerQueryRequest queryRequest) {
    try (QueryThreadContext ignore = QueryThreadContext.openForSseTest()) {
      return _queryExecutor.execute(queryRequest, QUERY_RUNNERS);
    }
  }

  private QueryContext getQueryContextForTimeSeries(String valueExpression, TimeBuckets timeBuckets, long offsetSeconds,
      AggInfo aggInfo, List<String> groupBy) {
    List<ExpressionContext> groupByExpList =
        groupBy.stream().map(RequestContextUtils::getExpression).collect(Collectors.toList());
    ExpressionContext timeExpression = RequestContextUtils.getExpression(TIME_SERIES_TIME_COL_NAME);
    ExpressionContext aggregateExpr =
        TimeSeriesAggregationFunction.create(TIME_SERIES_LANGUAGE_NAME, valueExpression, timeExpression,
            TimeUnit.SECONDS, offsetSeconds, timeBuckets, aggInfo);
    QueryContext.Builder builder = new QueryContext.Builder();
    builder.setTableName(OFFLINE_TABLE_NAME);
    builder.setAliasList(List.of());
    builder.setSelectExpressions(List.of(aggregateExpr));
    // We pass in null to group-by exp to get AggregationResultsBlock in response to test both group-by and agg paths.
    builder.setGroupByExpressions(groupByExpList.isEmpty() ? null : groupByExpList);
    builder.setLimit(Integer.MAX_VALUE);
    return builder.build();
  }
}
