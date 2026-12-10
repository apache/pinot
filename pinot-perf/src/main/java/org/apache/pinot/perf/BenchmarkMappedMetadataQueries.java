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
package org.apache.pinot.perf;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.pinot.common.request.PinotQuery;
import org.apache.pinot.core.operator.blocks.InstanceResponseBlock;
import org.apache.pinot.core.operator.blocks.results.BaseResultsBlock;
import org.apache.pinot.core.plan.Plan;
import org.apache.pinot.core.plan.maker.InstancePlanMakerImplV2;
import org.apache.pinot.core.plan.maker.PlanMaker;
import org.apache.pinot.core.query.config.SegmentPrunerConfig;
import org.apache.pinot.core.query.pruner.SegmentPrunerService;
import org.apache.pinot.core.query.pruner.SegmentPrunerStatistics;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;


/// Runs server-side pruning plus instance-plan execution over the segments of [BenchmarkMappedMetadataPruning],
/// comparing eager and mapped segment metadata for metadata-heavy single-stage query shapes.
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
public class BenchmarkMappedMetadataQueries {
  private static final PlanMaker PLAN_MAKER = new InstancePlanMakerImplV2();

  @State(Scope.Benchmark)
  public static class QueryShape {
    @Param({"COUNT_RANGE", "SCAN_SUM", "ORDER_BY_LIMIT", "METADATA_MIN_MAX"})
    public String _shape;

    PinotQuery _pinotQuery;
    Schema _schema;
    SegmentPrunerService _prunerService;
    ExecutorService _executor;

    @Setup(Level.Trial)
    public void setUp() {
      _pinotQuery = CalciteSqlParser.compileToPinotQuery(sql(_shape));
      _schema = BenchmarkMappedMetadataPruning.schema();
      _prunerService = new SegmentPrunerService(new SegmentPrunerConfig(new PinotConfiguration()));
      _executor = QueryThreadContext.contextAwareExecutorService(Executors.newFixedThreadPool(8));
    }

    @TearDown(Level.Trial)
    public void tearDown() {
      _executor.shutdownNow();
    }
  }

  private static String sql(String shape) {
    switch (shape) {
      case "COUNT_RANGE":
        return "SELECT COUNT(*) FROM T WHERE I BETWEEN 500000 AND 509999";
      case "SCAN_SUM":
        return "SELECT COUNT(*), SUM(L) FROM T WHERE D > 100.5 AND S <> 'x'";
      case "ORDER_BY_LIMIT":
        return "SELECT I, L FROM T ORDER BY I DESC LIMIT 10";
      case "METADATA_MIN_MAX":
        return "SELECT MIN(I), MAX(L), MIN(D) FROM T";
      default:
        throw new IllegalArgumentException(shape);
    }
  }

  @Benchmark
  @Threads(1)
  public BaseResultsBlock query(BenchmarkMappedMetadataPruning.Segments segments, QueryShape shape)
      throws Exception {
    return run(segments._segments, shape);
  }

  @Benchmark
  @Threads(8)
  public BaseResultsBlock query8Threads(BenchmarkMappedMetadataPruning.Segments segments, QueryShape shape)
      throws Exception {
    return run(segments._segments, shape);
  }

  private static BaseResultsBlock run(List<IndexSegment> segments, QueryShape shape)
      throws Exception {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(shape._pinotQuery);
    queryContext.setSchema(shape._schema);
    queryContext.setEndTimeMs(System.currentTimeMillis() + 60_000L);
    try (QueryThreadContext ignore = QueryThreadContext.openForSseTest()) {
      List<IndexSegment> selected =
          shape._prunerService.prune(segments, queryContext, new SegmentPrunerStatistics());
      List<SegmentContext> segmentContexts = new ArrayList<>(selected.size());
      for (IndexSegment segment : selected) {
        segmentContexts.add(new SegmentContext(segment));
      }
      Plan plan = PLAN_MAKER.makeInstancePlan(segmentContexts, queryContext, shape._executor);
      InstanceResponseBlock response = plan.execute();
      if (!response.getExceptions().isEmpty()) {
        throw new IllegalStateException("Query failed: " + response.getExceptions());
      }
      return response.getResultsBlock();
    }
  }
}
