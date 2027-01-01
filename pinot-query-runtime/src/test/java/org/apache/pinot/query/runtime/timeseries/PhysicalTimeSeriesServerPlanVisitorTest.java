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
package org.apache.pinot.query.runtime.timeseries;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.core.query.executor.QueryExecutor;
import org.apache.pinot.core.query.request.ServerQueryRequest;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.Query.Request.MetadataKeys;
import org.apache.pinot.tsdb.spi.AggInfo;
import org.apache.pinot.tsdb.spi.RangeTimeSeriesRequest;
import org.apache.pinot.tsdb.spi.TimeBuckets;
import org.apache.pinot.tsdb.spi.plan.LeafTimeSeriesPlanNode;
import org.apache.pinot.tsdb.spi.series.SimpleTimeSeriesBuilderFactory;
import org.apache.pinot.tsdb.spi.series.TimeSeriesBuilderFactoryProvider;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;



public class PhysicalTimeSeriesServerPlanVisitorTest {
  private static final String LANGUAGE = "m3ql";
  private static final int DUMMY_DEADLINE_MS = 10_000;
  private static final int SERIES_LIMIT = 1000;
  private static final Map<String, String> QUERY_OPTIONS = Map.of();

  @BeforeClass
  public void setUp() {
    TimeSeriesBuilderFactoryProvider.registerSeriesBuilderFactory(LANGUAGE, new SimpleTimeSeriesBuilderFactory());
  }

  @DataProvider
  public Object[][] leafScriptExpressions() {
    String marker = "abs(Groovy())";
    return new Object[][] {
        {marker, "", "orderCount", "cityName"},
        {"orderTime", marker + " > 0", "orderCount", "cityName"},
        {"orderTime", "", marker, "cityName"},
        {"orderTime", "", "orderCount", marker}
    };
  }

  @Test(dataProvider = "leafScriptExpressions")
  public void testRejectsScriptFunctions(String time, String filter, String value, String groupBy) {
    PhysicalTimeSeriesServerPlanVisitor visitor = new PhysicalTimeSeriesServerPlanVisitor(
        mock(QueryExecutor.class), mock(ExecutorService.class), mock(ServerMetrics.class));
    LeafTimeSeriesPlanNode leaf = new LeafTimeSeriesPlanNode("leaf", List.of(), "orderTable", time, TimeUnit.SECONDS,
        0L, filter, value, new AggInfo("SUM", false, Map.of()), List.of(groupBy), SERIES_LIMIT, QUERY_OPTIONS);
    TimeSeriesExecutionContext context = new TimeSeriesExecutionContext(LANGUAGE,
        TimeBuckets.ofSeconds(1000L, Duration.ofSeconds(10), 100), DUMMY_DEADLINE_MS, Map.of(), Map.of(), Map.of());

    assertThatThrownBy(() -> visitor.compileQueryContext(leaf, context))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Groovy functions are not supported in time-series worker plans");
  }

  @Test
  public void testCompileQueryContext() {
    final String planId = "id";
    final String tableName = "orderTable";
    final String timeColumn = "orderTime";
    final AggInfo aggInfo = new AggInfo("SUM", false, Map.of());
    final String filterExpr = "cityName = 'Chicago'";
    PhysicalTimeSeriesServerPlanVisitor serverPlanVisitor = new PhysicalTimeSeriesServerPlanVisitor(
        mock(QueryExecutor.class), mock(ExecutorService.class), mock(ServerMetrics.class));
    // Case-1: Without offset, simple column based group-by expression, simple column based value, and non-empty filter.
    {
      TimeSeriesExecutionContext context =
          new TimeSeriesExecutionContext(LANGUAGE, TimeBuckets.ofSeconds(1000L, Duration.ofSeconds(10), 100),
              DUMMY_DEADLINE_MS, Map.of(), Map.of(), Map.of());
      LeafTimeSeriesPlanNode leafNode =
          new LeafTimeSeriesPlanNode(planId, List.of(), tableName, timeColumn, TimeUnit.SECONDS, 0L,
              filterExpr, "orderCount", aggInfo, List.of("cityName"), SERIES_LIMIT,
              QUERY_OPTIONS);
      QueryContext queryContext = serverPlanVisitor.compileQueryContext(leafNode, context);
      assertThat(queryContext.getFilter().toString())
          .isEqualTo("(cityName = 'Chicago' AND orderTime > '990' AND orderTime <= '1990')");
      assertThat(isNumber(queryContext.getQueryOptions().get(QueryOptionKey.TIMEOUT_MS))).isTrue();
      assertThat(queryContext.getLimit()).isEqualTo(SERIES_LIMIT);
    }
    // Case-2: With offset, complex group-by expression, complex value, non-empty filter, 0 limit, query options.
    {
      Map<String, String> queryOptions = Map.of("numGroupsLimit", "1000");
      TimeSeriesExecutionContext context =
          new TimeSeriesExecutionContext(LANGUAGE, TimeBuckets.ofSeconds(1000L, Duration.ofSeconds(10), 100),
              DUMMY_DEADLINE_MS, Map.of(), Map.of(), Map.of());
      LeafTimeSeriesPlanNode leafNode =
          new LeafTimeSeriesPlanNode(planId, List.of(), tableName, timeColumn, TimeUnit.SECONDS, 10L,
              filterExpr, "orderCount*2", aggInfo, List.of("concat(cityName, stateName, '-')"),
              0 /* limit */, queryOptions);
      QueryContext queryContext = serverPlanVisitor.compileQueryContext(leafNode, context);
      assertThat(queryContext).isNotNull();
      assertThat(queryContext.getGroupByExpressions()).isNotNull();
      assertThat(queryContext.getGroupByExpressions().get(0).toString()).isEqualTo("concat(cityName,stateName,'-')");
      assertThat(queryContext.getFilter()).isNotNull();
      assertThat(queryContext.getFilter().toString())
          .isEqualTo("(cityName = 'Chicago' AND orderTime > '980' AND orderTime <= '1980')");
      assertThat(isNumber(queryContext.getQueryOptions().get(QueryOptionKey.TIMEOUT_MS))).isTrue();
      assertThat(queryContext.getLimit()).isEqualTo(RangeTimeSeriesRequest.DEFAULT_SERIES_LIMIT);
      assertThat(queryContext.getQueryOptions()).containsEntry("numGroupsLimit", "1000");
    }
  }

  @Test
  public void testLeafRequestCarriesOptionalSegments() {
    PhysicalTimeSeriesServerPlanVisitor serverPlanVisitor = new PhysicalTimeSeriesServerPlanVisitor(
        mock(QueryExecutor.class), mock(ExecutorService.class), mock(ServerMetrics.class));
    LeafTimeSeriesPlanNode leafNode = new LeafTimeSeriesPlanNode("leaf", List.of(), "orderTable", "orderTime",
        TimeUnit.SECONDS, 0L, "", "orderCount", new AggInfo("SUM", false, Map.of()), List.of(), SERIES_LIMIT,
        QUERY_OPTIONS);
    TimeSeriesExecutionContext context =
        new TimeSeriesExecutionContext(LANGUAGE, TimeBuckets.ofSeconds(1000L, Duration.ofSeconds(10), 100),
            DUMMY_DEADLINE_MS, Map.of(MetadataKeys.REQUEST_ID, "1", MetadataKeys.BROKER_ID, "broker"),
            Map.of("leaf", List.of("seg1")), Map.of("leaf", List.of("seg2")), Map.of());

    ServerQueryRequest request = serverPlanVisitor.compileLeafServerQueryRequest(leafNode, context);

    assertThat(request.getSegmentsToQuery()).containsExactly("seg1");
    assertThat(request.getOptionalSegments()).containsExactly("seg2");
  }

  private boolean isNumber(String s) {
    try {
      Long.parseLong(s);
      return true;
    } catch (NumberFormatException ignored) {
      return false;
    }
  }
}
