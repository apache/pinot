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
package org.apache.pinot.query.planner.physical.v2;

import com.google.common.base.Throwables;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.core.routing.MockRoutingManagerFactory;
import org.apache.pinot.core.routing.RoutingManager;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.QueryEnvironmentTestBase;
import org.apache.pinot.query.planner.physical.DispatchablePlanFragment;
import org.apache.pinot.query.planner.physical.DispatchableSubPlan;
import org.apache.pinot.query.routing.WorkerManager;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.utils.CommonConstants;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Verifies that the [LeafStageSegmentFilter] hook is applied to the leaf-stage segment assignment of the multi-stage
/// physical optimizer.
public class LeafStageSegmentFilterTest {
  private static final String QUERY = "SELECT * FROM c";

  private RoutingManager _routingManager;
  private TableCache _tableCache;

  @BeforeClass
  public void setUp() {
    MockRoutingManagerFactory factory = new MockRoutingManagerFactory(1, 2);
    for (Map.Entry<String, Schema> entry : QueryEnvironmentTestBase.TABLE_SCHEMAS.entrySet()) {
      factory.registerTable(entry.getValue(), entry.getKey());
    }
    for (Map.Entry<String, List<String>> entry : QueryEnvironmentTestBase.SERVER1_SEGMENTS.entrySet()) {
      for (String segment : entry.getValue()) {
        factory.registerSegment(1, entry.getKey(), segment);
      }
    }
    for (Map.Entry<String, List<String>> entry : QueryEnvironmentTestBase.SERVER2_SEGMENTS.entrySet()) {
      for (String segment : entry.getValue()) {
        factory.registerSegment(2, entry.getKey(), segment);
      }
    }
    factory.registerOptionalSegment(2, "c_OFFLINE", "c4");
    factory.registerOptionalSegment(2, "c_OFFLINE", "c5");
    _routingManager = factory.buildRoutingManager(null);
    _tableCache = factory.buildTableCache();
  }

  @Test
  public void testDefaultWorkerManagerKeepsAllSegments() {
    WorkerManager workerManager = new WorkerManager("Broker_localhost", "localhost", 3, _routingManager);
    assertLeafSegments(plan(workerManager, QUERY), Set.of("c1", "c2", "c3"), Set.of("c4", "c5"));
  }

  @Test
  public void testFilterNarrowsLeafSegmentsAndKeepsWorkers() {
    assertLeafSegments(plan(filterTableC(), QUERY), Set.of("c2"), Set.of("c4"));
  }

  @Test
  public void testLookupJoinAllowsFilteredFactTable() {
    String query = "SELECT /*+ joinOptions(join_strategy='lookup') */ c.col1, b.col2 "
        + "FROM c JOIN b_REALTIME b ON c.col1 = b.col1";
    assertLeafSegments(plan(filterTableC(), query), Set.of("c2"), Set.of("c4"));
  }

  @Test
  public void testLookupJoinRejectsFilteredDimensionTable() {
    String query = "SELECT /*+ joinOptions(join_strategy='lookup') */ b.col1, c.col2 "
        + "FROM b_REALTIME b JOIN c ON b.col1 = c.col1";
    QueryException exception = expectThrows(QueryException.class, () -> plan(filterTableC(), query));
    assertTrue(exception.getMessage().contains("Cannot filter segments of lookup join dimension table c"),
        exception.getMessage());
  }

  private WorkerManager filterTableC() {
    return new WorkerManager("Broker_localhost", "localhost", 3, _routingManager) {
      @Override
      public TableScanMetadata filterTableScanSegments(TableScanMetadata metadata,
          Map<String, String> queryOptions) {
        if (!metadata.getScannedTables().contains("c")) {
          return metadata;
        }
        Set<String> retained = Set.of("c2", "c4");
        Map<Integer, Map<String, SegmentsToQuery>> narrowed = new HashMap<>();
        for (Map.Entry<Integer, Map<String, SegmentsToQuery>> worker
            : metadata.getWorkedIdToSegmentsMap().entrySet()) {
          Map<String, SegmentsToQuery> byType = new HashMap<>();
          for (Map.Entry<String, SegmentsToQuery> segments : worker.getValue().entrySet()) {
            SegmentsToQuery segmentsToQuery = segments.getValue();
            byType.put(segments.getKey(),
                new SegmentsToQuery(segmentsToQuery.getSegments().stream().filter(retained::contains).toList(),
                    segmentsToQuery.getOptionalSegments().stream().filter(retained::contains).toList()));
          }
          narrowed.put(worker.getKey(), byType);
        }
        return new TableScanMetadata(metadata.getScannedTables(), narrowed, metadata.getTableOptions(),
            metadata.getUnavailableSegmentsMap(), metadata.getTimeBoundaryInfo());
      }
    };
  }

  @Test
  public void testFilterRemovingAllSegmentsKeepsWorkers() {
    WorkerManager workerManager = new WorkerManager("Broker_localhost", "localhost", 3, _routingManager) {
      @Override
      public TableScanMetadata filterTableScanSegments(TableScanMetadata metadata, Map<String, String> queryOptions) {
        Map<Integer, Map<String, SegmentsToQuery>> emptied = new HashMap<>();
        for (Integer workerId : metadata.getWorkedIdToSegmentsMap().keySet()) {
          emptied.put(workerId, Map.of("OFFLINE", new SegmentsToQuery(List.of())));
        }
        return new TableScanMetadata(metadata.getScannedTables(), emptied, metadata.getTableOptions(),
            metadata.getUnavailableSegmentsMap(), metadata.getTimeBoundaryInfo());
      }
    };
    assertLeafSegments(plan(workerManager, QUERY), Set.of(), Set.of());
  }

  @Test
  public void testFilterDroppingAWorkerIsRejected() {
    WorkerManager workerManager = new WorkerManager("Broker_localhost", "localhost", 3, _routingManager) {
      @Override
      public TableScanMetadata filterTableScanSegments(TableScanMetadata metadata, Map<String, String> queryOptions) {
        return new TableScanMetadata(metadata.getScannedTables(), Map.of(), metadata.getTableOptions(),
            metadata.getUnavailableSegmentsMap(), metadata.getTimeBoundaryInfo());
      }
    };
    QueryException exception = expectThrows(QueryException.class, () -> plan(workerManager, QUERY));
    assertTrue(exception.getMessage().contains("must keep the workers of the table scan c"), exception.getMessage());
  }

  @Test
  public void testFilterCannotRemoveWorkerInPlace() {
    WorkerManager workerManager = new WorkerManager("Broker_localhost", "localhost", 3, _routingManager) {
      @Override
      public TableScanMetadata filterTableScanSegments(TableScanMetadata metadata, Map<String, String> queryOptions) {
        metadata.getWorkedIdToSegmentsMap().remove(0);
        return metadata;
      }
    };
    QueryException exception = expectThrows(QueryException.class, () -> plan(workerManager, QUERY));
    assertTrue(Throwables.getRootCause(exception) instanceof UnsupportedOperationException, exception.getMessage());
  }

  private DispatchableSubPlan plan(WorkerManager workerManager, String query) {
    QueryEnvironment queryEnvironment = new QueryEnvironment(
        QueryEnvironment.configBuilder()
            .requestId(-1L)
            .database(CommonConstants.DEFAULT_DATABASE)
            .tableCache(_tableCache)
            .workerManager(workerManager)
            .defaultUsePhysicalOptimizer(true)
            .build());
    try (QueryEnvironment.CompiledQuery compiledQuery = queryEnvironment.compile(query)) {
      return compiledQuery.planQuery(0).getQueryPlan();
    }
  }

  private static void assertLeafSegments(DispatchableSubPlan plan, Set<String> expectedSegments,
      Set<String> expectedOptionalSegments) {
    DispatchablePlanFragment leaf = plan.getQueryStageMap().values().stream()
        .filter(fragment -> "c".equals(fragment.getTableName())).findFirst().orElseThrow();
    assertEquals(leaf.getWorkerIdToSegmentsMap().keySet(), Set.of(0, 1));
    Set<String> segments = new HashSet<>();
    Set<String> optionalSegments = new HashSet<>();
    for (Map<String, SegmentsToQuery> byType : leaf.getWorkerIdToSegmentsMap().values()) {
      SegmentsToQuery offline = byType.get("OFFLINE");
      segments.addAll(offline.getSegments());
      optionalSegments.addAll(offline.getOptionalSegments());
    }
    assertEquals(segments, expectedSegments);
    assertEquals(optionalSegments, expectedOptionalSegments);
  }
}
