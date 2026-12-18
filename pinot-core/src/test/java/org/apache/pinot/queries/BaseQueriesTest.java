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

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import javax.annotation.Nullable;
import org.apache.pinot.common.datatable.DataTable;
import org.apache.pinot.common.datatable.DataTableFactory;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.blocks.InstanceResponseBlock;
import org.apache.pinot.core.plan.Plan;
import org.apache.pinot.core.plan.maker.InstancePlanMakerImplV2;
import org.apache.pinot.core.plan.maker.PlanMaker;
import org.apache.pinot.core.query.executor.ServerQueryExecutorV1Impl;
import org.apache.pinot.core.query.optimizer.QueryOptimizer;
import org.apache.pinot.core.query.reduce.BrokerReduceService;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.core.transport.ServerRoutingInstance;
import org.apache.pinot.core.util.GapfillUtils;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.CommonConstants.Broker;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.sql.parsers.CalciteSqlCompiler;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.intellij.lang.annotations.Language;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;


/// Base class for queries tests.
public abstract class BaseQueriesTest {
  protected static final PlanMaker PLAN_MAKER = new InstancePlanMakerImplV2();
  protected static final QueryOptimizer OPTIMIZER = new QueryOptimizer();
  protected static final ExecutorService EXECUTOR_SERVICE =
      QueryThreadContext.contextAwareExecutorService(Executors.newFixedThreadPool(2));
  protected static final BrokerMetrics BROKER_METRICS = mock(BrokerMetrics.class);

  public final void shutdownExecutor() {
    EXECUTOR_SERVICE.shutdownNow();
  }

  @Language(value = "sql", prefix = "select * from table")
  protected abstract String getFilter();

  protected abstract IndexSegment getIndexSegment();

  protected abstract List<IndexSegment> getIndexSegments();

  protected List<List<IndexSegment>> getDistinctInstances() {
    return List.of(getIndexSegments());
  }

  /// The table schema the server passes with each query, as a server passes its table's schema. Override it to query a
  /// column the schema has but a segment does not hold, which the server then reads as the column's default value.
  /// `null` (the default) passes none.
  @Nullable
  protected Schema getSchema() {
    return null;
  }

  /// Run query on single index segment.
  ///
  /// Use this to test a single operator.
  @SuppressWarnings({"rawtypes", "unchecked"})
  protected <T extends Operator> T getOperator(@Language("sql") String query) {
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    PinotQuery serverPinotQuery = GapfillUtils.stripGapfill(pinotQuery);
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(serverPinotQuery);
    queryContext.setSchema(getSchema());
    return (T) PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(getIndexSegment()), queryContext).run();
  }

  /// Run query with hard-coded filter on single index segment.
  ///
  /// Use this to test a single operator.
  @SuppressWarnings("rawtypes")
  protected <T extends Operator> T getOperatorWithFilter(@Language("sql") String query) {
    return getOperator(query + getFilter());
  }

  /// Run query on multiple index segments.
  ///
  /// Use this to test the whole flow from server to broker.
  ///
  /// Unless explicitly override getDistinctInstances or initialize 2 distinct index segments in test, the result
  /// should be equivalent to querying 4 identical index segments.
  /// In order to query 2 distinct instances, the caller of this function should handle initializing 2 instances with
  /// different index segments in the test and overriding getDistinctInstances.
  /// This can be particularly useful to test statistical aggregation functions.
  /// @see StatisticalQueriesTest for an example use case.
  protected BrokerResponseNative getBrokerResponse(@Language("sql") String query) {
    return getBrokerResponse(query, PLAN_MAKER);
  }

  /// Run query with hard-coded filter on multiple index segments.
  ///
  /// Use this to test the whole flow from server to broker.
  ///
  /// Unless explicitly override getDistinctInstances or initialize 2 distinct index segments in test, the result
  /// should be equivalent to querying 4 identical index segments.
  /// In order to query 2 distinct instances, the caller of this function should handle initializing 2 instances with
  /// different index segments in the test and overriding getDistinctInstances.
  /// This can be particularly useful to test statistical aggregation functions.
  /// @see StatisticalQueriesTest for an example use case.
  protected BrokerResponseNative getBrokerResponseWithFilter(@Language("sql") String query) {
    return getBrokerResponse(query + getFilter());
  }

  /// Run query on multiple index segments with custom plan maker.
  ///
  /// Use this to test the whole flow from server to broker.
  ///
  /// Unless explicitly override getDistinctInstances or initialize 2 distinct index segments in test, the result
  /// should be equivalent to querying 4 identical index segments.
  /// In order to query 2 distinct instances, the caller of this function should handle initializing 2 instances with
  /// different index segments in the test and overriding getDistinctInstances.
  /// This can be particularly useful to test statistical aggregation functions.
  /// @see StatisticalQueriesTest for an example use case.
  protected BrokerResponseNative getBrokerResponse(@Language("sql") String query, PlanMaker planMaker) {
    return getBrokerResponse(query, planMaker, null);
  }

  /// Run query on multiple index segments.
  ///
  /// Use this to test the whole flow from server to broker.
  ///
  /// Unless explicitly override getDistinctInstances or initialize 2 distinct index segments in test, the result
  /// should be equivalent to querying 4 identical index segments.
  /// In order to query 2 distinct instances, the caller of this function should handle initializing 2 instances with
  /// different index segments in the test and overriding getDistinctInstances.
  /// This can be particularly useful to test statistical aggregation functions.
  /// @see StatisticalQueriesTest for an example use case.
  protected BrokerResponseNative getBrokerResponse(@Language("sql") String query,
      @Nullable Map<String, String> extraQueryOptions) {
    return getBrokerResponse(query, PLAN_MAKER, extraQueryOptions);
  }

  /// Run query on multiple index segments with custom plan maker and queryOptions.
  ///
  /// Use this to test the whole flow from server to broker.
  ///
  /// Unless explicitly override getDistinctInstances or initialize 2 distinct index segments in test, the result
  /// should be equivalent to querying 4 identical index segments.
  /// In order to query 2 distinct instances, the caller of this function should handle initializing 2 instances with
  /// different index segments in the test and overriding getDistinctInstances.
  /// This can be particularly useful to test statistical aggregation functions.
  /// @see StatisticalQueriesTest for an example use case.
  private BrokerResponseNative getBrokerResponse(@Language("sql") String query, PlanMaker planMaker,
      @Nullable Map<String, String> extraQueryOptions) {
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    if (extraQueryOptions != null) {
      Map<String, String> queryOptions = pinotQuery.getQueryOptions();
      if (queryOptions == null) {
        queryOptions = new HashMap<>();
        pinotQuery.setQueryOptions(queryOptions);
      }
      queryOptions.putAll(extraQueryOptions);
    }
    return getBrokerResponse(pinotQuery, planMaker);
  }

  /// Run query on multiple index segments with custom plan maker.
  ///
  /// Use this to test the whole flow from server to broker.
  ///
  /// Unless explicitly override getDistinctInstances or initialize 2 distinct index segments in test, the result
  /// should be equivalent to querying 4 identical index segments.
  /// In order to query 2 distinct instances, the caller of this function should handle initializing 2 instances with
  /// different index segments in the test and overriding getDistinctInstances.
  /// This can be particularly useful to test statistical aggregation functions.
  /// @see StatisticalQueriesTest for an example use case.
  protected BrokerResponseNative getBrokerResponse(PinotQuery pinotQuery, PlanMaker planMaker) {
    List<List<IndexSegment>> instances = getDistinctInstances();
    if (instances.size() == 2) {
      return getBrokerResponseDistinctInstances(pinotQuery, planMaker);
    }

    // Server side
    PinotQuery serverPinotQuery = GapfillUtils.stripGapfill(pinotQuery);
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(pinotQuery);
    QueryContext serverQueryContext =
        serverPinotQuery == pinotQuery ? queryContext : QueryContextConverterUtils.getQueryContext(serverPinotQuery);
    serverQueryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
    serverQueryContext.setSchema(getSchema());
    byte[] serializedResponse;
    try (QueryThreadContext ignore = QueryThreadContext.openForSseTest()) {
      Plan plan =
          planMaker.makeInstancePlan(getSegmentContexts(getIndexSegments()), serverQueryContext, EXECUTOR_SERVICE);
      InstanceResponseBlock instanceResponse =
          queryContext.isExplain() ? ServerQueryExecutorV1Impl.executeDescribeExplain(plan, queryContext)
              : plan.execute();
      serializedResponse = instanceResponse.toDataTable().toBytes();
    } catch (TimeoutException | IOException e) {
      throw new RuntimeException(e);
    }

    // Broker side
    Map<ServerRoutingInstance, DataTable> dataTableMap = new HashMap<>();
    try {
      // For multi-threaded BrokerReduceService, we cannot reuse the same data-table
      dataTableMap.put(new ServerRoutingInstance("localhost", 1234, TableType.OFFLINE),
          DataTableFactory.getDataTable(serializedResponse));
      dataTableMap.put(new ServerRoutingInstance("localhost", 1234, TableType.REALTIME),
          DataTableFactory.getDataTable(serializedResponse));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    BrokerRequest brokerRequest = CalciteSqlCompiler.convertToBrokerRequest(pinotQuery);
    BrokerRequest serverBrokerRequest =
        serverPinotQuery == pinotQuery ? brokerRequest : CalciteSqlCompiler.convertToBrokerRequest(serverPinotQuery);
    return reduceOnDataTable(brokerRequest, serverBrokerRequest, dataTableMap);
  }

  private static List<SegmentContext> getSegmentContexts(List<IndexSegment> indexSegments) {
    List<SegmentContext> segmentContexts = new ArrayList<>(indexSegments.size());
    indexSegments.forEach(s -> segmentContexts.add(new SegmentContext(s)));
    return segmentContexts;
  }

  protected BrokerResponseNative reduceOnDataTable(BrokerRequest brokerRequest, BrokerRequest serverBrokerRequest,
      Map<ServerRoutingInstance, DataTable> dataTableMap) {
    BrokerReduceService brokerReduceService =
        new BrokerReduceService(new PinotConfiguration(Map.of(Broker.CONFIG_OF_MAX_REDUCE_THREADS_PER_QUERY, 2)));
    try (QueryThreadContext ignore = QueryThreadContext.openForSseTest()) {
      return brokerReduceService.reduceOnDataTable(brokerRequest, serverBrokerRequest, dataTableMap,
          Broker.DEFAULT_BROKER_TIMEOUT_MS, BROKER_METRICS);
    } finally {
      brokerReduceService.shutDown();
    }
  }

  /// Run optimized query on multiple index segments.
  ///
  /// Use this to test the whole flow from server to broker.
  ///
  /// Unless explicitly override getDistinctInstances or initialize 2 distinct index segments in test, the result
  /// should be equivalent to querying 4 identical index segments.
  /// In order to query 2 distinct instances, the caller of this function should handle initializing 2 instances with
  /// different index segments in the test and overriding getDistinctInstances.
  /// This can be particularly useful to test statistical aggregation functions.
  /// @see StatisticalQueriesTest for an example use case.
  protected BrokerResponseNative getBrokerResponseForOptimizedQuery(@Language("sql") String query,
      @Nullable Schema schema) {
    PinotQuery pinotQuery = CalciteSqlParser.compileToPinotQuery(query);
    OPTIMIZER.optimize(pinotQuery, schema);
    return getBrokerResponse(pinotQuery, PLAN_MAKER);
  }

  /// Run query on multiple index segments with custom plan maker.
  /// This test is particularly useful for testing statistical aggregation functions such as COVAR_POP, COVAR_SAMP, etc.
  ///
  /// Use this to test the whole flow from server to broker.
  ///
  /// The result will be equivalent to querying 2 distinct instances.
  /// The caller of this function should handle initializing 2 instances with different index segments in the test and
  /// overriding getDistinctInstances.
  /// This can be particularly useful to test statistical aggregation functions.
  /// @see StatisticalQueriesTest for an example use case.
  private BrokerResponseNative getBrokerResponseDistinctInstances(PinotQuery pinotQuery, PlanMaker planMaker) {
    // Server side
    PinotQuery serverPinotQuery = GapfillUtils.stripGapfill(pinotQuery);
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(pinotQuery);
    QueryContext serverQueryContext =
        serverPinotQuery == pinotQuery ? queryContext : QueryContextConverterUtils.getQueryContext(serverPinotQuery);
    serverQueryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
    serverQueryContext.setSchema(getSchema());
    List<List<IndexSegment>> instances = getDistinctInstances();
    assert instances.size() == 2;
    byte[][] serializedResponses = new byte[2][];
    for (int i = 0; i < 2; i++) {
      try (QueryThreadContext ignore = QueryThreadContext.openForSseTest()) {
        Plan plan =
            planMaker.makeInstancePlan(getSegmentContexts(instances.get(i)), serverQueryContext, EXECUTOR_SERVICE);
        InstanceResponseBlock instanceResponse =
            queryContext.isExplain() ? ServerQueryExecutorV1Impl.executeDescribeExplain(plan, queryContext)
                : plan.execute();
        serializedResponses[i] = instanceResponse.toDataTable().toBytes();
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }

    // Broker side
    Map<ServerRoutingInstance, DataTable> dataTableMap = new HashMap<>();
    try {
      // For multi-threaded BrokerReduceService, we cannot reuse the same data-table
      dataTableMap.put(new ServerRoutingInstance("localhost", 1234, TableType.OFFLINE),
          DataTableFactory.getDataTable(serializedResponses[0]));
      dataTableMap.put(new ServerRoutingInstance("localhost", 1234, TableType.REALTIME),
          DataTableFactory.getDataTable(serializedResponses[1]));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    BrokerRequest brokerRequest = CalciteSqlCompiler.convertToBrokerRequest(pinotQuery);
    BrokerRequest serverBrokerRequest =
        serverPinotQuery == pinotQuery ? brokerRequest : CalciteSqlCompiler.convertToBrokerRequest(serverPinotQuery);
    return reduceOnDataTable(brokerRequest, serverBrokerRequest, dataTableMap);
  }

  protected void validateBeforeAfterQueryResults(List<Object[]> beforeResults, List<Object[]> afterResults) {
    assertEquals(beforeResults.size(), afterResults.size());
    for (int i = 0; i < beforeResults.size(); i++) {
      Object[] resultRow1 = beforeResults.get(i);
      Object[] resultRow2 = afterResults.get(i);
      assertEquals(resultRow1.length, resultRow2.length);
      for (int j = 0; j < resultRow1.length; j++) {
        assertEquals(resultRow1[j], resultRow2[j]);
      }
    }
  }
}
