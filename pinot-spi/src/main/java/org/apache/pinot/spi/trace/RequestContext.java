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
package org.apache.pinot.spi.trace;

import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.pinot.spi.exception.QueryErrorCode;


public interface RequestContext {
  long getOfflineSystemActivitiesCpuTimeNs();

  void setOfflineSystemActivitiesCpuTimeNs(long offlineSystemActivitiesCpuTimeNs);

  long getRealtimeSystemActivitiesCpuTimeNs();

  void setRealtimeSystemActivitiesCpuTimeNs(long realtimeSystemActivitiesCpuTimeNs);

  long getOfflineResponseSerializationCpuTimeNs();

  void setOfflineResponseSerializationCpuTimeNs(long offlineResponseSerializationCpuTimeNs);

  long getOfflineTotalCpuTimeNs();

  void setOfflineTotalCpuTimeNs(long offlineTotalCpuTimeNs);

  long getRealtimeResponseSerializationCpuTimeNs();

  void setRealtimeResponseSerializationCpuTimeNs(long realtimeResponseSerializationCpuTimeNs);

  long getRealtimeTotalCpuTimeNs();

  void setRealtimeTotalCpuTimeNs(long realtimeTotalCpuTimeNs);

  String getBrokerId();

  String getOfflineServerTenant();

  String getRealtimeServerTenant();

  long getRequestId();

  default boolean isSampledRequest() {
    return false;
  }

  long getRequestArrivalTimeMillis();

  long getReduceTimeMillis();

  void setErrorCode(QueryErrorCode errorCode);

  void setQuery(String pql);

  void setQueryFingerprint(QueryFingerprint queryFingerprint);

  void setTableName(String tableName);

  void setTableNames(List<String> tableNames);

  void setQueryProcessingTime(long processingTimeMillis);

  void setBrokerId(String brokerId);

  void setOfflineServerTenant(String offlineServerTenant);

  void setRealtimeServerTenant(String realtimeServerTenant);

  void setRequestId(long requestId);

  void setRequestArrivalTimeMillis(long requestArrivalTimeMillis);

  void setReduceTimeNanos(long reduceTimeNanos);

  void setFanoutType(FanoutType fanoutType);

  FanoutType getFanoutType();

  void setNumUnavailableSegments(int numUnavailableSegments);

  int getNumUnavailableSegments();

  int getErrorCode();

  String getQuery();

  QueryFingerprint getQueryFingerprint();

  String getTableName();

  List<String> getTableNames();

  /// Records the exact table name used for a cursor query, including nested queries.
  default void addAuthorizedQueryTable(String table) {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    if (tracker != null) {
      tracker.authorizedQueryTables().add(table);
    }
  }

  /// Returns the resolved query tables, or null when they were not tracked.
  @Nullable
  default Set<String> getAuthorizedQueryTables() {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    return tracker != null ? Set.copyOf(tracker.authorizedQueryTables()) : null;
  }

  /// Records the exact name used for policy lookup on a logical scan.
  default void addAuthorizedLogicalTable(String table) {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    if (tracker != null) {
      tracker.logicalTables().add(table);
    }
  }

  /// Returns the logical scans of the cursor, or null when they were not tracked.
  @Nullable
  default Set<String> getAuthorizedLogicalTables() {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    return tracker != null ? Set.copyOf(tracker.logicalTables()) : null;
  }

  /// Records the physical sources authorized for a logical table, including nested queries.
  default void addAuthorizedPhysicalTables(Set<String> tables) {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    if (tracker != null) {
      tracker.physicalTables().addAll(tables);
    }
  }

  /// Returns the original physical sources, or null when they were not tracked.
  @Nullable
  default Set<String> getAuthorizedPhysicalTables() {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    return tracker != null ? Set.copyOf(tracker.physicalTables()) : null;
  }

  /// Records ordinary tables read by a completed broker subquery.
  default void addCursorSubqueryTables(Set<String> tables) {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    if (tracker != null) {
      tracker.queryTables().addAll(tables);
    }
  }

  /// Returns ordinary subquery dependencies, or null when this context does not track them.
  @Nullable
  default Set<String> getCursorSubqueryTables() {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    return tracker != null ? Set.copyOf(tracker.queryTables()) : null;
  }

  /// Records dimension tables verified by the broker for this request.
  default void addAuthorizedLookupTables(Set<String> tableNames) {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    if (tracker != null) {
      tracker.lookupTables().addAll(tableNames);
    }
  }

  /// Returns the dimension tables to reauthorize when serving a stored result, or null if they were not tracked.
  @Nullable
  default Set<String> getAuthorizedLookupTables() {
    CursorDependencyTracker tracker = CursorDependencyTracker.get(this);
    return tracker != null ? Set.copyOf(tracker.lookupTables()) : null;
  }

  long getProcessingTimeMillis();

  long getTotalDocs();

  long getNumDocsScanned();

  long getNumEntriesScannedInFilter();

  long getNumEntriesScannedPostFilter();

  long getNumSegmentsQueried();

  long getNumSegmentsProcessed();

  long getNumSegmentsMatched();

  int getNumServersQueried();

  int getNumServersResponded();

  long getOfflineThreadCpuTimeNs();

  long getRealtimeThreadCpuTimeNs();

  long getOfflineThreadMemAllocatedBytes();
  void setOfflineThreadMemAllocatedBytes(long offlineThreadMemAllocatedBytes);

  long getRealtimeThreadMemAllocatedBytes();
  void setRealtimeThreadMemAllocatedBytes(long realtimeThreadMemAllocatedBytes);

  long getOfflineResponseSerMemAllocatedBytes();
  void setOfflineResponseSerMemAllocatedBytes(long offlineResponseSerMemAllocatedBytes);

  long getRealtimeResponseSerMemAllocatedBytes();
  void setRealtimeResponseSerMemAllocatedBytes(long realtimeResponseSerMemAllocatedBytes);

  long getOfflineTotalMemAllocatedBytes();
  void setOfflineTotalMemAllocatedBytes(long offlineTotalMemAllocatedBytes);

  long getRealtimeTotalMemAllocatedBytes();
  void setRealtimeTotalMemAllocatedBytes(long realtimeTotalMemAllocatedBytes);

  boolean isGroupsTrimmed();

  boolean isNumGroupsLimitReached();

  int getNumExceptions();

  boolean hasValidTableName();

  int getNumRowsResultSet();

  void setProcessingTimeMillis(long processingTimeMillis);

  void setTotalDocs(long totalDocs);

  void setNumDocsScanned(long numDocsScanned);

  void setNumEntriesScannedInFilter(long numEntriesScannedInFilter);

  void setNumEntriesScannedPostFilter(long numEntriesScannedPostFilter);

  void setNumSegmentsQueried(long numSegmentsQueried);

  void setNumSegmentsProcessed(long numSegmentsProcessed);

  void setNumSegmentsMatched(long numSegmentsMatched);

  void setOfflineThreadCpuTimeNs(long offlineThreadCpuTimeNs);

  void setRealtimeThreadCpuTimeNs(long realtimeThreadCpuTimeNs);

  void setNumServersQueried(int numServersQueried);

  void setNumServersResponded(int numServersResponded);

  void setGroupsTrimmed(boolean groupsTrimmed);

  void setNumGroupsLimitReached(boolean numGroupsLimitReached);

  void setMseLiteLeafStageLimitReached(boolean mseLiteLeafStageLimitReached);

  void setNumExceptions(int numExceptions);

  void setNumRowsResultSet(int numRowsResultSet);

  void setReduceTimeMillis(long reduceTimeMillis);

  long getNumConsumingSegmentsQueried();

  void setNumConsumingSegmentsQueried(long numConsumingSegmentsQueried);

  long getNumConsumingSegmentsProcessed();

  void setNumConsumingSegmentsProcessed(long numConsumingSegmentsProcessed);

  long getNumConsumingSegmentsMatched();

  void setNumConsumingSegmentsMatched(long numConsumingSegmentsMatched);

  long getMinConsumingFreshnessTimeMs();

  void setMinConsumingFreshnessTimeMs(long minConsumingFreshnessTimeMs);

  long getNumSegmentsPrunedByBroker();

  void setNumSegmentsPrunedByBroker(long numSegmentsPrunedByBroker);

  long getNumSegmentsPrunedByServer();

  void setNumSegmentsPrunedByServer(long numSegmentsPrunedByServer);

  long getNumSegmentsPrunedInvalid();

  void setNumSegmentsPrunedInvalid(long numSegmentsPrunedInvalid);

  long getNumSegmentsPrunedByLimit();

  void setNumSegmentsPrunedByLimit(long numSegmentsPrunedByLimit);

  long getNumSegmentsPrunedByValue();

  void setNumSegmentsPrunedByValue(long numSegmentsPrunedByValue);

  long getExplainPlanNumEmptyFilterSegments();

  void setExplainPlanNumEmptyFilterSegments(long explainPlanNumEmptyFilterSegments);

  long getExplainPlanNumMatchAllFilterSegments();

  void setExplainPlanNumMatchAllFilterSegments(long explainPlanNumMatchAllFilterSegments);

  Map<String, String> getTraceInfo();

  void setTraceInfo(Map<String, String> traceInfo);

  List<String> getProcessingExceptions();

  void setProcessingExceptions(List<String> processingExceptions);

  /// @return Map of allowlisted request header keys (in lowercase) to list of header values
  Map<String, List<String>> getRequestHttpHeaders();

  /// While setting the http request headers here, we send the keys in lower-case to be in parity with the
  /// case-insensitive nature of Http.
  /// @param requestHttpHeaders Map of request header keys (in lowercase) to list of header values
  void setRequestHttpHeaders(Map<String, List<String>> requestHttpHeaders);

  enum FanoutType {
    OFFLINE, REALTIME, HYBRID
  }
}
