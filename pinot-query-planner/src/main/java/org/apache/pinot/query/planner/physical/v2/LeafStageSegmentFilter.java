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


/// Filters the required and optional segments the broker dispatches for a physical table scan in the V2 optimizer.
/// Upsert servers can add recently loaded segments during acquisition to keep updated rows visible, including segments
/// removed from the broker's assignment. The planner rejects a filter that narrows the dimension side of a lookup
/// join because the server looks up keys in the full dimension table.
///
/// The filter runs for scans of physical tables only; scans of logical tables are not passed to it.
///
/// Treat the input as read-only because its segment lists can be shared with the routing table. To narrow the
/// assignment, return new metadata with filtered required and optional lists for each affected worker and table type.
/// Keep every worker ID, even when both lists are empty, because the scan's distribution already uses those IDs.
/// Preserve the time boundary and copy the unavailable-segments map if it also needs filtering.
public interface LeafStageSegmentFilter {

  /// Returns the metadata to use for the scan, which can be the given instance when nothing is filtered.
  ///
  /// @param metadata the physical table scan metadata built from the routing table
  /// @param queryOptions the query options of the request
  TableScanMetadata filterTableScanSegments(TableScanMetadata metadata, Map<String, String> queryOptions);
}
