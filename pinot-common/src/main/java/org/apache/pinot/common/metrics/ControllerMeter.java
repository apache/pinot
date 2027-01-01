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
package org.apache.pinot.common.metrics;

import org.apache.pinot.common.Utils;


/// Meters for the controller.
public enum ControllerMeter implements AbstractMetrics.Meter {
  HELIX_ZOOKEEPER_RECONNECTS("reconnects", true),
  HEALTHCHECK_OK_CALLS("healthcheck", true),
  HEALTHCHECK_BAD_CALLS("healthcheck", true),
  CONTROLLER_INSTANCE_POST_ERROR("InstancePostError", true),
  CONTROLLER_INSTANCE_DELETE_ERROR("InstanceDeleteError", true),
  CONTROLLER_SEGMENT_UPLOAD_ERROR("SegmentUploadError", true),
  CONTROLLER_SCHEMA_UPLOAD_ERROR("SchemaUploadError", true),
  CONTROLLER_TABLE_ADD_ERROR("TableAddError", true),
  CONTROLLER_TABLE_UPDATE_ERROR("TableUpdateError", true),
  CONTROLLER_TABLE_SCHEMA_UPDATE_ERROR("TableSchemaUpdateError", true),
  CONTROLLER_TABLE_TENANT_UPDATE_ERROR("TableTenantUpdateError", true),
  CONTROLLER_TABLE_TENANT_CREATE_ERROR("TableTenantCreateError", true),
  CONTROLLER_TABLE_TENANT_DELETE_ERROR("TableTenantDeleteError", true),
  CONTROLLER_REALTIME_TABLE_SEGMENT_ASSIGNMENT_ERROR("errors", true),
  CONTROLLER_LEADERSHIP_CHANGE_WITHOUT_CALLBACK("leadershipChangeWithoutCallback", true),
  LLC_STATE_MACHINE_ABORTS("aborts", false),
  LLC_ZOOKEEPER_FETCH_FAILURES("failures", false),
  LLC_ZOOKEEPER_UPDATE_FAILURES("failures", false),
  LLC_STREAM_DATA_LOSS("dataLoss", false),
  CONTROLLER_PERIODIC_TASK_RUN("periodicTaskRun", false),
  CONTROLLER_PERIODIC_TASK_ERROR("periodicTaskError", false),
  CONTROLLER_TABLE_SEGMENT_UPLOAD_ERROR("TableSegmentUploadError", false),
  PERIODIC_TASK_ERROR("periodicTaskError", false),
  // Recommendations count definitions needing an update on each scan, including warning-only scans.
  CONFIG_MIGRATION_RECOMMENDED("configMigrationRecommended", false),
  SCHEMA_MIGRATION_RECOMMENDED("schemaMigrationRecommended", false),
  // Config migration: a table config or schema was upgraded to a newer version and persisted.
  CONFIG_MIGRATION_SUCCESS("configMigrationSuccess", false),
  // Config migration: a table's config/schema migration failed (validation, or lost the CAS race and will retry).
  CONFIG_MIGRATION_FAILURE("configMigrationFailure", false),
  NUMBER_TIMES_SCHEDULE_TASKS_CALLED("tasks", true),
  NUMBER_TASKS_SUBMITTED("tasks", false),
  NUMBER_SEGMENT_UPLOAD_TIMEOUT_EXCEEDED("SegmentUploadTimeouts", true),
  // Segment replace api failure metrics
  NUMBER_START_REPLACE_FAILURE("NumStartReplaceFailure", false),
  NUMBER_END_REPLACE_FAILURE("NumEndReplaceFailure", false),
  NUMBER_REVERT_REPLACE_FAILURE("NumRevertReplaceFailure", false),
  CRON_SCHEDULER_JOB_TRIGGERED("cronSchedulerJobTriggered", false),
  CRON_SCHEDULER_JOB_SKIPPED("cronSchedulerJobSkipped", false),
  LLC_SEGMENTS_DEEP_STORE_UPLOAD_RETRY_SUCCESS("LLCSegmentDeepStoreUploadRetrySuccess", false),
  LLC_SEGMENTS_DEEP_STORE_UPLOAD_RETRY_ERROR("LLCSegmentDeepStoreUploadRetryError", false),
  SEGMENT_MISSING_DEEP_STORE_LINK("RealtimeSegmentMissingDeepStoreLink", false),
  // Number of ERROR-segment repairs the periodic repair pass failed to initiate: a reset that could not be sent, or a
  // re-ingestion trigger that failed. Counted once per affected segment per pass, so a segment that fails again on a
  // later pass is counted again. Repairs skipped by policy, and repairs that fail asynchronously after they were sent,
  // are not counted.
  LLC_ERROR_SEGMENT_REPAIR_FAILURES("failures", false),
  DELETED_TMP_SEGMENT_COUNT("DeletedTmpSegmentCount", false),
  REALTIME_METADATA_TAR_MOVE_FAILURE("RealtimeMetadataTarMoveFailure", false),
  REALTIME_METADATA_TAR_INVALIDATE_FAILURE("RealtimeMetadataTarInvalidateFailure", false),
  TABLE_REBALANCE_FAILURE_DETECTED("TableRebalanceFailureDetected", false),
  TABLE_REBALANCE_RETRY("TableRebalanceRetry", false),
  TABLE_REBALANCE_RETRY_TOO_MANY_TIMES("TableRebalanceRetryTooManyTimes", false),
  NUMBER_ADHOC_TASKS_SUBMITTED("adhocTasks", false),
  IDEAL_STATE_UPDATE_FAILURE("IdealStateUpdateFailure", false),
  IDEAL_STATE_UPDATE_RETRY("IdealStateUpdateRetry", false),
  IDEAL_STATE_UPDATE_SUCCESS("IdealStateUpdateSuccess", false),
  SEGMENT_SIZE_AUTO_REDUCTION("SegmentSizeAutoReduction", false),
  // Total Bytes read from deep store
  DEEP_STORE_READ_BYTES_COMPLETED("deepStoreReadBytesCompleted", true),
  // Total Bytes written to deep store
  DEEP_STORE_WRITE_BYTES_COMPLETED("deepStoreWriteBytesCompleted", true),
  // Tracks failures encountered while fetching partition group metadata
  PARTITION_GROUP_METADATA_FETCH_ERROR("failures", true),
  OFFSET_AUTO_RESET_SKIPPED_OFFSETS("autoResetSkippedOffsets", false),
  OFFSET_AUTO_RESET_BACKFILL_OFFSETS("autoResetBackfillOffsets", false),
  // Audit logging metrics
  AUDIT_REQUEST_FAILURES("failures", true),
  AUDIT_RESPONSE_FAILURES("failures", true),
  AUDIT_REQUEST_PAYLOAD_TRUNCATED("count", true),
  // Page cache warmup metrics
  PAGE_CACHE_WARMUP_REQUESTS("pageCacheWarmupRequests", true),
  PAGE_CACHE_WARMUP_REQUEST_ERRORS("pageCacheWarmupRequestErrors", true),
  // Segments whose replicas fail the validDocIds consensus in the generator of any upsert compaction task
  UPSERT_COMPACT_MERGE_SEGMENT_SKIPPED_CONSENSUS_FAILURE("UpsertCompactMergeSegmentsSkipped", false),
  // Query workload propagation metrics
  QUERY_WORKLOAD_PROPAGATION_COUNT("count", true),
  QUERY_WORKLOAD_PROPAGATION_ERROR("count", true),
  QUERY_WORKLOAD_MESSAGES_COUNT("count", true),
  QUERY_WORKLOAD_MESSAGES_ERROR("count", true),
  QUERY_WORKLOAD_COMPUTE_INSTANCE_COST_COUNT("count", true),
  QUERY_WORKLOAD_COMPUTE_INSTANCE_COST_ERROR("count", true),
  QUERY_WORKLOAD_LISTENER_CHANGES_COUNT("count", true),
  QUERY_WORKLOAD_REQUEST_DROPPED("count", true),
  QUERY_WORKLOAD_HTTP_CALLBACK_DROPPED("count", true),
  // Number of segment-delete requests rejected because the targets participate in a live segment lineage entry.
  LINEAGE_BLOCKED_DELETE_COUNT("LineageBlockedDeleteCount", false),
  // Storage quota breach detected for a table whose enforcement mode is ENFORCED or SHADOW (not DISABLED)
  STORAGE_QUOTA_EXCEEDED("StorageQuotaExceeded", false),
  // Segment uploads rejected for being outside the table retention window.
  OUT_OF_RETENTION_SEGMENT_UPLOAD_REJECTED("OutOfRetentionSegmentUploadRejected", true);

  private final String _brokerMeterName;
  private final String _unit;
  private final boolean _global;

  ControllerMeter(String unit, boolean global) {
    _unit = unit;
    _global = global;
    _brokerMeterName = Utils.toCamelCase(name().toLowerCase());
  }

  @Override
  public String getMeterName() {
    return _brokerMeterName;
  }

  @Override
  public String getUnit() {
    return _unit;
  }

  /// Returns true if the metric is global (not attached to a particular resource)
  ///
  /// @return true if the metric is global
  @Override
  public boolean isGlobal() {
    return _global;
  }
}
