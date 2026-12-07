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


/// Extension point that lets the V2 physical optimizer narrow the segments that a physical leaf-stage table scan reads,
/// once the routing table has been turned into a per-worker assignment. It is the V2 counterpart of the
/// `WorkerManager` hook that the V1 worker assignment calls for the same purpose.
///
/// The filter runs for scans of physical tables only; scans of logical tables are not passed to it.
///
/// An implementation must keep every worker id of the metadata it is given, because the data distribution of the scan
/// was already derived from those workers. A worker whose segments are all filtered out stays in the assignment with
/// empty segment lists. A worker's `SegmentsToQuery` holds its optional segments next to its segments, and the server
/// queries the optional segments it has loaded, so a filter has to narrow both lists. Segments can be removed only by
/// replacing the per-worker `SegmentsToQuery` (or the whole map): the objects and maps that are handed over can be
/// shared with the routing table, and the inner maps can be immutable, so they must not be modified in place. The same
/// goes for the unavailable-segments map, which the caller does not filter: a filter that wants to change it returns a
/// new metadata with a copy. The time boundary is not filtered either.
public interface LeafStageSegmentFilter {

  /// Returns the metadata to use for the scan, which can be the given instance when nothing is filtered.
  ///
  /// @param metadata the physical table scan metadata built from the routing table
  /// @param queryOptions the query options of the request
  TableScanMetadata filterTableScanSegments(TableScanMetadata metadata, Map<String, String> queryOptions);
}
