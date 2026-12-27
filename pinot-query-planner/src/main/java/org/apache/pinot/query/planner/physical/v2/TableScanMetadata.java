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

import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.core.routing.LogicalTableRouteInfo;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.core.routing.timeboundary.TimeBoundaryInfo;


/// Additional metadata for the [org.apache.pinot.query.planner.physical.v2.nodes.PhysicalTableScan].
public class TableScanMetadata {
  private final Set<String> _scannedTables;
  /// Stores workerId, which is an integer, to the segment mapping. The segment mapping is a map from table-type to the
  /// segments to query. Used for physical tables.
  ///
  /// ```
  /// {
  ///   0: {
  ///     "OFFLINE": ["segment1", "segment2"],
  ///     "REALTIME": ["segment3"]
  ///   },
  ///   1: {
  ///     ...
  ///   }
  /// }
  /// ```
  private final Map<Integer, Map<String, SegmentsToQuery>> _workedIdToSegmentsMap;
  /// Stores workerId to the segment mapping for logical tables. The segment mapping is a map from
  /// physical table name (with type suffix) to the segments to query. Used for logical tables.
  ///
  /// ```
  /// {
  ///   0: {
  ///     "orders_OFFLINE": ["segment1", "segment2"],
  ///     "orders_REALTIME": ["segment3"],
  ///     "orders_archive_OFFLINE": ["segment4"]
  ///   },
  ///   1: {
  ///     ...
  ///   }
  /// }
  /// ```
  @Nullable
  private final Map<Integer, Map<String, SegmentsToQuery>> _workerIdToLogicalTableSegmentsMap;
  private final Map<String, String> _tableOptions;
  /// The unavailable segments of the scanned table, keyed by the table name as it is in the scanned tables.
  private final Map<String, Set<String>> _unavailableSegmentsMap;
  @Nullable
  private final TimeBoundaryInfo _timeBoundaryInfo;
  /// The route info of the scanned logical table, `null` for the scan of a physical table.
  @Nullable
  private final LogicalTableRouteInfo _logicalTableRouteInfo;

  /// Constructor for physical table scan metadata.
  public TableScanMetadata(Set<String> scannedTables, Map<Integer, Map<String, SegmentsToQuery>> workedIdToSegmentsMap,
      Map<String, String> tableOptions, Map<String, Set<String>> unavailableSegmentsMap,
      @Nullable TimeBoundaryInfo timeBoundaryInfo) {
    _scannedTables = scannedTables;
    _workedIdToSegmentsMap = workedIdToSegmentsMap;
    _workerIdToLogicalTableSegmentsMap = null;
    _tableOptions = tableOptions;
    _unavailableSegmentsMap = unavailableSegmentsMap;
    _timeBoundaryInfo = timeBoundaryInfo;
    _logicalTableRouteInfo = null;
  }

  /// Constructor for logical table scan metadata.
  public TableScanMetadata(Set<String> scannedTables,
      Map<Integer, Map<String, SegmentsToQuery>> workerIdToLogicalTableSegmentsMap,
      Map<String, String> tableOptions, Map<String, Set<String>> unavailableSegmentsMap,
      @Nullable TimeBoundaryInfo timeBoundaryInfo, LogicalTableRouteInfo logicalTableRouteInfo) {
    _scannedTables = scannedTables;
    _workedIdToSegmentsMap = null;
    _workerIdToLogicalTableSegmentsMap = workerIdToLogicalTableSegmentsMap;
    _tableOptions = tableOptions;
    _unavailableSegmentsMap = unavailableSegmentsMap;
    _timeBoundaryInfo = timeBoundaryInfo;
    _logicalTableRouteInfo = logicalTableRouteInfo;
  }

  public Set<String> getScannedTables() {
    return _scannedTables;
  }

  @Nullable
  public Map<Integer, Map<String, SegmentsToQuery>> getWorkedIdToSegmentsMap() {
    return _workedIdToSegmentsMap;
  }

  @Nullable
  public Map<Integer, Map<String, SegmentsToQuery>> getWorkerIdToLogicalTableSegmentsMap() {
    return _workerIdToLogicalTableSegmentsMap;
  }

  public Map<String, String> getTableOptions() {
    return _tableOptions;
  }

  public Map<String, Set<String>> getUnavailableSegmentsMap() {
    return _unavailableSegmentsMap;
  }

  @Nullable
  public TimeBoundaryInfo getTimeBoundaryInfo() {
    return _timeBoundaryInfo;
  }

  @Nullable
  public LogicalTableRouteInfo getLogicalTableRouteInfo() {
    return _logicalTableRouteInfo;
  }

  public boolean isLogicalTable() {
    return _logicalTableRouteInfo != null;
  }
}
