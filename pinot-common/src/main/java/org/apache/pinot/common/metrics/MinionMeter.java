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


public enum MinionMeter implements AbstractMetrics.Meter {
  HEALTH_CHECK_GOOD_CALLS("healthChecks", true),
  HEALTH_CHECK_BAD_CALLS("healthChecks", true),
  NUMBER_TASKS("tasks", false),
  NUMBER_TASKS_EXECUTED("tasks", false),
  NUMBER_TASKS_COMPLETED("tasks", false),
  NUMBER_TASKS_CANCELLED("tasks", false),
  NUMBER_TASKS_FAILED("tasks", false),
  NUMBER_TASKS_FATAL_FAILED("tasks", false),
  SEGMENT_UPLOAD_FAIL_COUNT("segments", false),
  SEGMENT_DOWNLOAD_FAIL_COUNT("segments", false),
  SEGMENT_DOWNLOAD_COUNT("segments", false),
  SEGMENT_UPLOAD_COUNT("segments", false),
  SEGMENT_BYTES_DOWNLOADED("bytes", false),
  SEGMENT_BYTES_UPLOADED("bytes", false),
  RECORDS_PROCESSED_COUNT("rows", false),
  RECORDS_PURGED_COUNT("rows", false),
  COMPACTED_RECORDS_COUNT("rows", false),
  TRANSFORMATION_ERROR_COUNT("rows", false),
  DROPPED_RECORD_COUNT("rows", false),
  CORRUPTED_RECORD_COUNT("rows", false),
  STAR_TREE_INDEX_BUILD_FAILURES("segments", false),
  // Single-segment conversion task skipped because the segment CRC in ZK changed after the task was generated
  SEGMENT_CRC_CHANGED_TASK_SKIPPED("segments", false),
  // Upsert compaction: CRC checks and skips before the compacted segment is built
  UPSERT_COMPACTION_DOWNLOADED_SEGMENT_CRC_MISMATCH("segments", false),
  UPSERT_COMPACTION_VALID_DOC_IDS_FETCH_FAILURES("segments", false),
  UPSERT_COMPACTION_EMPTY_VALID_DOC_IDS_SKIPPED("segments", false);

  private final String _meterName;
  private final String _unit;
  private final boolean _global;

  MinionMeter(String unit, boolean global) {
    _meterName = Utils.toCamelCase(name().toLowerCase());
    _unit = unit;
    _global = global;
  }

  @Override
  public String getMeterName() {
    return _meterName;
  }

  @Override
  public String getUnit() {
    return _unit;
  }

  @Override
  public boolean isGlobal() {
    return _global;
  }
}
