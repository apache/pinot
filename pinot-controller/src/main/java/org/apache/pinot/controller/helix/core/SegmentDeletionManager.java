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
package org.apache.pinot.controller.helix.core;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.helix.AccessOption;
import org.apache.helix.HelixAdmin;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.controller.LeadControllerManager;
import org.apache.pinot.core.segment.processing.lifecycle.PinotSegmentLifecycleEventListenerManager;
import org.apache.pinot.core.segment.processing.lifecycle.impl.SegmentDeletionEventDetails;
import org.apache.pinot.materializedview.consistency.MaterializedViewConsistencyManager;
import org.apache.pinot.segment.local.utils.SegmentPushUtils;
import org.apache.pinot.spi.config.table.SegmentsValidationAndRetentionConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.filesystem.FileMetadata;
import org.apache.pinot.spi.filesystem.PinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.utils.TimeUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class SegmentDeletionManager {

  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentDeletionManager.class);
  private static final long MAX_DELETION_DELAY_SECONDS = 300L;  // Maximum of 5 minutes back-off to retry the deletion
  private static final long DEFAULT_DELETION_DELAY_SECONDS = 2L;

  // Retention date format will be written as suffix to deleted segments under `Deleted_Segments` folder. for example:
  // `Deleted_Segments/myTable/myTable_mySegment_0__RETENTION_UNTIL__202202021200` to indicate that this segment
  // file will be permanently deleted after Feb 2nd 2022 12PM.
  public static final String DELETED_SEGMENTS = "Deleted_Segments";
  private static final String RETENTION_UNTIL_SEPARATOR = "__RETENTION_UNTIL__";
  // Retained sidecars live in a separate root, <dataDir>/Deleted_Segments_Metadata/<table>/<enc(seg)><retentionSuffix>,
  // so they never share a directory with archived segments (any name inside Deleted_Segments/<table>/ can equal some
  // segment ID).
  public static final String DELETED_SEGMENTS_METADATA = "Deleted_Segments_Metadata";
  // DateTimeFormatter is immutable and thread-safe; this is shared by the deletion executor, table deletion and the
  // RetentionManager sweep.
  private static final DateTimeFormatter RETENTION_DATE_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMddHHmm").withZone(ZoneOffset.UTC);
  private static final String DELIMITER = "/";

  public static final int NUM_AGED_SEGMENTS_TO_DELETE_PER_ATTEMPT = 1000;
  private static final int OBJECT_DELETION_TIMEOUT = 5;
  private static final int MAX_BATCH_DELETION_TIMEOUT_SECONDS = 600; // 10 minutes

  private final ScheduledExecutorService _executorService;
  private final String _dataDir;
  private final String _helixClusterName;
  private final HelixAdmin _helixAdmin;
  private final ZkHelixPropertyStore<ZNRecord> _propertyStore;
  private final long _defaultDeletedSegmentsRetentionMs;
  private final boolean _preserveDeletedSegmentMetadata;
  private volatile MaterializedViewConsistencyManager _materializedViewConsistencyManager;

  // Guards _pendingSegments, _retryingSegments and _busyRawTables.
  private final Object _taskLock = new Object();
  // Segments that wait for deletion. One waiting task serves each table and retention pair.
  private final Map<PendingKey, Set<String>> _pendingSegments = new HashMap<>();
  // Segments that wait for a retry, for each table and retention pair.
  private final Map<PendingKey, Set<String>> _retryingSegments = new HashMap<>();
  // Raw names of tables with a running task. OFFLINE and REALTIME tables can share one deep-store directory.
  private final Set<String> _busyRawTables = new HashSet<>();

  private record PendingKey(String tableName, @Nullable Long deletedSegmentsRetentionMs) {
  }

  public SegmentDeletionManager(String dataDir, HelixAdmin helixAdmin, String helixClusterName,
      ZkHelixPropertyStore<ZNRecord> propertyStore, int deletedSegmentsRetentionInDays) {
    this(dataDir, helixAdmin, helixClusterName, propertyStore, deletedSegmentsRetentionInDays, false);
  }

  public SegmentDeletionManager(String dataDir, HelixAdmin helixAdmin, String helixClusterName,
      ZkHelixPropertyStore<ZNRecord> propertyStore, int deletedSegmentsRetentionInDays,
      boolean preserveDeletedSegmentMetadata) {
    this(dataDir, helixAdmin, helixClusterName, propertyStore, deletedSegmentsRetentionInDays,
        preserveDeletedSegmentMetadata, 1);
  }

  public SegmentDeletionManager(String dataDir, HelixAdmin helixAdmin, String helixClusterName,
      ZkHelixPropertyStore<ZNRecord> propertyStore, int deletedSegmentsRetentionInDays,
      boolean preserveDeletedSegmentMetadata, int numThreads) {
    this(dataDir, helixAdmin, helixClusterName, propertyStore, deletedSegmentsRetentionInDays,
        preserveDeletedSegmentMetadata, Executors.newScheduledThreadPool(Math.max(1, numThreads),
            new ThreadFactoryBuilder().setNameFormat("PinotHelixResourceManagerExecutorService-%d").build()));
  }

  /// Lets tests control when scheduled tasks run.
  @VisibleForTesting
  protected SegmentDeletionManager(String dataDir, HelixAdmin helixAdmin, String helixClusterName,
      ZkHelixPropertyStore<ZNRecord> propertyStore, int deletedSegmentsRetentionInDays,
      boolean preserveDeletedSegmentMetadata, ScheduledExecutorService executorService) {
    _dataDir = dataDir;
    _helixAdmin = helixAdmin;
    _helixClusterName = helixClusterName;
    _propertyStore = propertyStore;
    _defaultDeletedSegmentsRetentionMs = TimeUnit.DAYS.toMillis(deletedSegmentsRetentionInDays);

    _executorService = executorService;
    _preserveDeletedSegmentMetadata = preserveDeletedSegmentMetadata;
  }

  public void stop() {
    _executorService.shutdownNow();
  }

  public void registerMaterializedViewConsistencyManager(
      MaterializedViewConsistencyManager materializedViewConsistencyManager) {
    _materializedViewConsistencyManager = materializedViewConsistencyManager;
  }

  protected void notifyMaterializedViewConsistencyManager(String tableName, List<String> segmentsToDelete) {
    MaterializedViewConsistencyManager mgr = _materializedViewConsistencyManager;
    if (mgr == null || segmentsToDelete.isEmpty()) {
      return;
    }
    try {
      long minStart = Long.MAX_VALUE;
      long maxEnd = Long.MIN_VALUE;
      boolean sawSegmentWithoutTime = false;
      for (String segmentId : segmentsToDelete) {
        SegmentZKMetadata meta = ZKMetadataProvider.getSegmentZKMetadata(_propertyStore, tableName, segmentId);
        if (meta != null) {
          long startMs = meta.getStartTimeMs();
          long endMs = meta.getEndTimeMs();
          if (startMs >= 0 && endMs >= 0) {
            minStart = Math.min(minStart, startMs);
            maxEnd = Math.max(maxEnd, endMs);
          } else {
            sawSegmentWithoutTime = true;
          }
        }
      }
      String rawTableName = TableNameBuilder.extractRawTableName(tableName);
      if (sawSegmentWithoutTime) {
        // At least one deleted segment lacked time-range metadata. To avoid leaking stale
        // VALID partitions in any dependent MV, signal a full-range invalidation. The
        // consistency manager's BUCKET_MISSING_MARK_CAP bounds blast radius for long-history MVs.
        LOGGER.warn("Base table {} segment deletion includes segments without startTime/endTime; "
            + "treating as full-range MV invalidation.", tableName);
        mgr.onBaseTableFullInvalidation(rawTableName);
      } else if (minStart != Long.MAX_VALUE && maxEnd != Long.MIN_VALUE) {
        mgr.onBaseTableDataChange(rawTableName, minStart, maxEnd);
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to notify MV consistency manager for segment deletion on table: {}", tableName, e);
    }
  }

  public void deleteSegments(String tableName, Collection<String> segmentIds) {
    deleteSegments(tableName, segmentIds, (Long) null);
  }

  public void deleteSegments(String tableName, Collection<String> segmentIds, @Nullable TableConfig tableConfig) {
    deleteSegments(tableName, segmentIds, getRetentionMsFromTableConfig(tableConfig));
  }

  /// Adds the segments to the waiting task of the table and retention. Segments that already wait, or wait for a retry
  /// with the same retention, are skipped, so callers that send a segment again do not repeat the work.
  public void deleteSegments(String tableName, Collection<String> segmentIds,
      @Nullable Long deletedSegmentsRetentionMs) {
    PendingKey pendingKey = new PendingKey(tableName, deletedSegmentsRetentionMs);
    synchronized (_taskLock) {
      Set<String> retryingSegments = _retryingSegments.getOrDefault(pendingKey, Set.of());
      Set<String> pendingSegments = _pendingSegments.get(pendingKey);
      boolean hasWaitingTask = pendingSegments != null;
      if (!hasWaitingTask) {
        pendingSegments = new LinkedHashSet<>();
      }
      for (String segmentId : segmentIds) {
        if (!retryingSegments.contains(segmentId)) {
          pendingSegments.add(segmentId);
        }
      }
      if (hasWaitingTask || pendingSegments.isEmpty()) {
        return;
      }
      _pendingSegments.put(pendingKey, pendingSegments);
    }
    scheduleTask(tableName, pendingKey, null, deletedSegmentsRetentionMs, DEFAULT_DELETION_DELAY_SECONDS,
        DEFAULT_DELETION_DELAY_SECONDS);
  }

  /// Schedules a retry of the given segments. Retries keep their own back-off and do not join the waiting task.
  /// Segments that already wait for a retry with the same retention are skipped.
  protected void deleteSegmentsWithDelay(String tableName, Collection<String> segmentIds,
      Long deletedSegmentsRetentionMs, long deletionDelaySeconds) {
    List<String> segmentsToRetry = new ArrayList<>(segmentIds.size());
    synchronized (_taskLock) {
      Set<String> retryingSegments = _retryingSegments.computeIfAbsent(
          new PendingKey(tableName, deletedSegmentsRetentionMs), k -> new HashSet<>());
      for (String segmentId : segmentIds) {
        if (retryingSegments.add(segmentId)) {
          segmentsToRetry.add(segmentId);
        }
      }
    }
    if (!segmentsToRetry.isEmpty()) {
      scheduleTask(tableName, null, segmentsToRetry, deletedSegmentsRetentionMs, deletionDelaySeconds,
          deletionDelaySeconds);
    }
  }

  /// Runs the waiting task of `pendingKey`, or else the given `segmentIds`.
  private void scheduleTask(String tableName, @Nullable PendingKey pendingKey, @Nullable Collection<String> segmentIds,
      @Nullable Long deletedSegmentsRetentionMs, long deletionDelaySeconds, long scheduleDelaySeconds) {
    _executorService.schedule(
        () -> runTask(tableName, pendingKey, segmentIds, deletedSegmentsRetentionMs, deletionDelaySeconds),
        scheduleDelaySeconds, TimeUnit.SECONDS);
  }

  private void runTask(String tableName, @Nullable PendingKey pendingKey, @Nullable Collection<String> segmentIds,
      @Nullable Long deletedSegmentsRetentionMs, long deletionDelaySeconds) {
    String rawTableName = TableNameBuilder.extractRawTableName(tableName);
    Collection<String> segmentsToDelete;
    synchronized (_taskLock) {
      if (!_busyRawTables.add(rawTableName)) {
        // Another task of this raw table runs. Check again later, so one slow table holds at most one thread.
        scheduleTask(tableName, pendingKey, segmentIds, deletedSegmentsRetentionMs, deletionDelaySeconds,
            DEFAULT_DELETION_DELAY_SECONDS);
        return;
      }
      if (pendingKey != null) {
        segmentsToDelete = _pendingSegments.remove(pendingKey);
      } else {
        segmentsToDelete = segmentIds;
        _retryingSegments.computeIfPresent(new PendingKey(tableName, deletedSegmentsRetentionMs), (k, retrying) -> {
          retrying.removeAll(segmentIds);
          return retrying.isEmpty() ? null : retrying;
        });
      }
    }
    try {
      deleteSegmentFromPropertyStoreAndLocal(tableName, segmentsToDelete, deletedSegmentsRetentionMs,
          deletionDelaySeconds);
    } catch (Exception e) {
      // Do not replay the batch. The queue is in memory, and retention sends segments with ZK metadata again.
      LOGGER.error("Failed to delete {} segments from table: {}, dropping the batch", segmentsToDelete.size(),
          tableName, e);
    } finally {
      synchronized (_taskLock) {
        _busyRawTables.remove(rawTableName);
      }
    }
  }

  protected void deleteSegmentFromPropertyStoreAndLocal(String tableName, Collection<String> segmentIds,
      Long deletedSegmentsRetentionMs, long deletionDelay) {
    List<String> segmentsToDelete;
    try {
      segmentsToDelete = filterSegmentsToDelete(tableName, segmentIds);
    } catch (Exception e) {
      LOGGER.error("Failed to read deletion eligibility for {} segments from table: {}", segmentIds.size(), tableName,
          e);
      rescheduleRetry(tableName, segmentIds, deletedSegmentsRetentionMs, deletionDelay);
      return;
    }
    if (segmentsToDelete == null) {
      // ExternalView or IdealState was unavailable; skip the whole batch
      return;
    }

    Set<String> deletedSegments = new HashSet<>();
    if (!segmentsToDelete.isEmpty()) {
      // Capture segment time ranges before ZK metadata is removed (for MV dirty marking)
      notifyMaterializedViewConsistencyManager(tableName, segmentsToDelete);

      // Notify all active listeners here
      PinotSegmentLifecycleEventListenerManager.getInstance()
          .notifyListeners(new SegmentDeletionEventDetails(tableName, segmentsToDelete));

      deletedSegments = deleteSegmentsFromPropertyStore(tableName, segmentsToDelete);

      // Best effort remove segments from deep store.
      // If this fails (e.g. controller crashes, deep store unavailable), future runs of RetentionManager
      // will attempt to delete orphan deep store entries. Check getSegmentsToDeleteFromDeepstore()
      try {
        removeSegmentsFromStoreInBatch(tableName, deletedSegments, deletedSegmentsRetentionMs);
      } catch (Exception e) {
        LOGGER.error("Failed to remove {} segments of table: {} from deep store", deletedSegments.size(), tableName,
            e);
      }
    }

    Set<String> segmentsToRetryLater = new HashSet<>(segmentIds);
    segmentsToRetryLater.removeAll(deletedSegments);

    LOGGER.info("Deleted {} segments from table {}:{}", deletedSegments.size(), tableName,
        deletedSegments.size() <= 5 ? deletedSegments : "");

    if (!segmentsToRetryLater.isEmpty()) {
      rescheduleRetry(tableName, segmentsToRetryLater, deletedSegmentsRetentionMs, deletionDelay);
    }
  }

  /// Check if segment got removed from ExternalView or IdealState
  /// Returns `null` when the ExternalView or IdealState is unavailable
  protected List<String> filterSegmentsToDelete(String tableName, Collection<String> segmentIds) {
    ExternalView externalView = _helixAdmin.getResourceExternalView(_helixClusterName, tableName);
    IdealState idealState = _helixAdmin.getResourceIdealState(_helixClusterName, tableName);
    if (externalView == null || idealState == null) {
      LOGGER.warn("Resource: {} is not set up in idealState or ExternalView, won't do anything", tableName);
      return null;
    }

    List<String> segmentsToDelete = new ArrayList<>(segmentIds.size());
    try {
      for (String segmentId : segmentIds) {
        Map<String, String> segmentToInstancesMapFromExternalView = externalView.getStateMap(segmentId);
        Map<String, String> segmentToInstancesMapFromIdealStates = idealState.getInstanceStateMap(segmentId);
        if ((segmentToInstancesMapFromExternalView == null || segmentToInstancesMapFromExternalView.isEmpty()) && (
            segmentToInstancesMapFromIdealStates == null || segmentToInstancesMapFromIdealStates.isEmpty())) {
          segmentsToDelete.add(segmentId);
        }
      }
    } catch (Exception e) {
      LOGGER.warn("Caught exception while checking helix states for table: {}", tableName, e);
      segmentsToDelete.clear();
      segmentsToDelete.addAll(segmentIds);
    }
    return segmentsToDelete;
  }

  /// Removes the property-store znodes for the given segments
  /// Returns the set of segments that were successfully deleted.
  protected Set<String> deleteSegmentsFromPropertyStore(String tableName, List<String> segmentsToDelete) {
    // Use a LinkedHashSet so deep-store deletion preserves the input order (deterministic) rather
    // than HashSet bucket order, while keeping the Set semantics callers rely on.
    Set<String> deletedSegments = new LinkedHashSet<>(segmentsToDelete.size());
    List<String> propStorePathList = new ArrayList<>(segmentsToDelete.size());
    for (String segmentId : segmentsToDelete) {
      String segmentPropertyStorePath = ZKMetadataProvider.constructPropertyStorePathForSegment(tableName, segmentId);
      propStorePathList.add(segmentPropertyStorePath);
    }

    boolean[] deleteSuccessful = _propertyStore.remove(propStorePathList, AccessOption.PERSISTENT);
    int numFailed = 0;
    Exception firstFailure = null;
    for (int i = 0; i < deleteSuccessful.length; i++) {
      final String segmentId = segmentsToDelete.get(i);
      if (deleteSuccessful[i]) {
        deletedSegments.add(segmentId);
      } else {
        // The batch remove API takes a non-recursive ZK path: it cannot delete a znode that has
        // accumulated children. Fall back to the single-path remove API, which falls back to a
        // recursive delete on the same NotEmpty failure. Skip when the znode is already gone
        // (the batch call may have failed simply because the entry did not exist).
        String segmentPath = propStorePathList.get(i);
        boolean exists;
        try {
          exists = _propertyStore.exists(segmentPath, AccessOption.PERSISTENT);
        } catch (Exception e) {
          // The segment is not added to deletedSegments, so the caller retries it.
          numFailed++;
          if (firstFailure == null) {
            firstFailure = e;
          }
          continue;
        }
        // A remove that throws is not caught: it can have deleted the record, so a retry is not safe.
        if (exists && !_propertyStore.remove(segmentPath, AccessOption.PERSISTENT)) {
          LOGGER.info("Could not delete {} from propertystore", segmentPath);
        } else {
          deletedSegments.add(segmentId);
        }
      }
    }
    if (numFailed > 0) {
      LOGGER.warn("Failed to delete {} segments of table: {} from propertystore, retrying them", numFailed, tableName,
          firstFailure);
    }
    return deletedSegments;
  }

  /// Reschedules the segments that could not be deleted this pass, applying the exponential back-off
  /// (capped at [#MAX_DELETION_DELAY_SECONDS]). No-op when empty, interrupted, or shutting down.
  protected void rescheduleRetry(String tableName, Collection<String> segmentsToRetryLater,
      Long deletedSegmentsRetentionMs, long deletionDelay) {
    if (segmentsToRetryLater.isEmpty() || _executorService.isShutdown() || Thread.currentThread().isInterrupted()) {
      return;
    }
    long effectiveDeletionDelay = Math.min(deletionDelay * 2, MAX_DELETION_DELAY_SECONDS);
    LOGGER.info("Postponing deletion of {} segments from table {}", segmentsToRetryLater.size(), tableName);
    deleteSegmentsWithDelay(tableName, segmentsToRetryLater, deletedSegmentsRetentionMs, effectiveDeletionDelay);
  }

  public void removeSegmentsFromStoreInBatch(String tableNameWithType, Collection<String> segments,
      @Nullable Long deletedSegmentsRetentionMs) {
    if (_dataDir == null) {
      LOGGER.info("dataDir is not configured, won't delete segment from disk for table: {}", tableNameWithType);
      return;
    }

    long retentionMs =
        (deletedSegmentsRetentionMs == null) ? _defaultDeletedSegmentsRetentionMs : deletedSegmentsRetentionMs;
    String rawTableName = TableNameBuilder.extractRawTableName(tableNameWithType);
    String sharedView = null;
    if (!segments.isEmpty() && TableNameBuilder.isRealtimeTableResource(tableNameWithType)) {
      // Legacy REALTIME tables can share the raw-name storage directory with an OFFLINE view.
      String offlineTableName = rawTableName + "_" + TableType.OFFLINE;
      TableConfig offlineConfig = ZKMetadataProvider.getTableConfig(_propertyStore, offlineTableName, false, false);
      if ((offlineConfig != null && offlineConfig.isMaterializedView())
          || _propertyStore.exists(
              ZKMetadataProvider.constructPropertyStorePathForMaterializedViewDefinition(offlineTableName),
              AccessOption.PERSISTENT)) {
        sharedView = offlineTableName;
      }
    }

    List<URI> filesToDelete = new ArrayList<>();
    List<URI> metadataFilesToDelete = new ArrayList<>();

    PinotFS pinotFS = PinotFSFactory.create(URIUtils.getUri(_dataDir).getScheme());

    boolean preserveMetadata = _preserveDeletedSegmentMetadata && retentionMs > 0;
    if (preserveMetadata && isRootNameOfLiveTable(DELETED_SEGMENTS_METADATA)) {
      LOGGER.warn("A live table is named {}, so that directory cannot also be the segment metadata archive root; "
          + "deleting the metadata of table: {} instead of archiving it", DELETED_SEGMENTS_METADATA, rawTableName);
      preserveMetadata = false;
    }

    int numFailed = 0;
    Exception firstFailure = null;
    for (String segmentId : segments) {
      try {
        if (sharedView != null && ZKMetadataProvider.isSegmentExisted(_propertyStore, sharedView, segmentId)) {
          LOGGER.debug("Preserving segment {} still referenced by materialized view {}", segmentId, sharedView);
          continue;
        }
        URI fileToDeleteURI = getFileToDeleteURI(rawTableName, segmentId);
        if (fileToDeleteURI == null) {
          continue;
        }
        if (retentionMs <= 0) {
          filesToDelete.add(fileToDeleteURI);
        } else {
          moveSegmentsToDeletedDir(segmentId, deletedSegmentsRetentionMs, rawTableName, pinotFS, fileToDeleteURI,
              preserveMetadata);
        }
        // Segment metadata in deep store is an optimization, to avoid downloading the segment to parse its metadata.
        // With retention > 0 and preservation enabled it is kept together with the segment (see
        // moveSegmentsToDeletedDir); otherwise it is deleted.
        if (!preserveMetadata) {
          try {
            metadataFilesToDelete.add(
                SegmentPushUtils.generateSegmentMetadataURI(fileToDeleteURI.toString(), segmentId));
          } catch (URISyntaxException e) {
            LOGGER.warn("Could not generate segment metadata URI for segment: {}", segmentId, e);
          }
        }
      } catch (Exception e) {
        // One failing segment does not stop the others. Retention removes the files it leaves in deep store.
        numFailed++;
        if (firstFailure == null) {
          firstFailure = e;
        }
      }
    }
    if (numFailed > 0) {
      LOGGER.warn("Failed to remove {} segments of table: {} from deep store", numFailed, rawTableName, firstFailure);
    }

    try {
      if (!filesToDelete.isEmpty()) {
        LOGGER.info("Deleting {} segment files", filesToDelete.size());
        pinotFS.deleteBatch(filesToDelete, true);
      }
      if (!metadataFilesToDelete.isEmpty()) {
        LOGGER.info("Deleting {} segment metadata files", metadataFilesToDelete.size());
        pinotFS.deleteBatch(metadataFilesToDelete, true);
      }
    } catch (IOException e) {
      LOGGER.warn("Could not delete segment/metadata files", e);
    }
  }

  private void moveSegmentsToDeletedDir(String segmentId, Long deletedSegmentsRetentionMs, String rawTableName,
      PinotFS pinotFS,
      URI fileToDeleteURI, boolean preserveMetadata) {
    // move the segment file to deleted segments first and let retention manager handler the deletion
    // The retention suffix is computed once (it is minute granular) so the segment and its metadata expire in the same
    // sweep. No suffix when deletedSegmentsRetentionMs is null: expiry then falls back to lastModified.
    String retentionSuffix = deletedSegmentsRetentionMs == null ? "" : getRetentionSuffix(deletedSegmentsRetentionMs);
    String deletedFileName = URIUtils.encode(segmentId) + retentionSuffix;
    URI deletedSegmentMoveDestURI = URIUtils.getUri(_dataDir, DELETED_SEGMENTS, rawTableName, deletedFileName);
    try {
      if (pinotFS.exists(fileToDeleteURI)) {
        // Overwrites the file if it already exists in the target directory.
        if (pinotFS.move(fileToDeleteURI, deletedSegmentMoveDestURI, true)) {
          // Updates last modified.
          // Touch is needed here so that removeAgedDeletedSegments() works correctly.
          pinotFS.touch(deletedSegmentMoveDestURI);
          LOGGER.info("Moved segment {} from {} to {}", segmentId, fileToDeleteURI.toString(),
              deletedSegmentMoveDestURI.toString());
        } else {
          LOGGER.warn("Failed to move segment {} from {} to {}", segmentId, fileToDeleteURI.toString(),
              deletedSegmentMoveDestURI.toString());
        }
      } else {
        LOGGER.warn("Failed to find local segment file for segment {}", fileToDeleteURI.toString());
      }
    } catch (IOException e) {
      LOGGER.warn("Could not move segment {} from {} to {}", segmentId, fileToDeleteURI.toString(),
          deletedSegmentMoveDestURI.toString(), e);
    }
    if (preserveMetadata) {
      // Even if the segment object vanished after it was located, so no orphan sidecar is left in the live directory.
      moveSegmentMetadataToDeletedDir(pinotFS, fileToDeleteURI, segmentId, rawTableName, retentionSuffix);
    }
  }

  private void moveSegmentMetadataToDeletedDir(PinotFS pinotFS, URI segmentFileUri, String segmentId,
      String rawTableName, String retentionSuffix) {
    // Same retention suffix as the archived segment so both expire together; the separate root cannot collide with it.
    try {
      URI segmentMetadataUri = SegmentPushUtils.generateSegmentMetadataURI(segmentFileUri.toString(), segmentId);
      if (!pinotFS.exists(segmentMetadataUri)) {
        return;
      }
      URI deletedMetadataUri = URIUtils.getUri(_dataDir, DELETED_SEGMENTS_METADATA, rawTableName,
          URIUtils.encode(segmentId) + retentionSuffix);
      if (pinotFS.move(segmentMetadataUri, deletedMetadataUri, true)) {
        pinotFS.touch(deletedMetadataUri);
        LOGGER.info("Moved segment metadata {} from {} to {}", segmentId, segmentMetadataUri, deletedMetadataUri);
      } else {
        LOGGER.warn("Failed to move segment metadata {} from {} to {}", segmentId, segmentMetadataUri,
            deletedMetadataUri);
      }
    } catch (IOException e) {
      LOGGER.warn("Could not move segment metadata {} from {}", segmentId, segmentFileUri, e);
    } catch (URISyntaxException e) {
      LOGGER.warn("Could not parse segment uri {}", segmentFileUri, e);
    }
  }


  /// Retrieves the URI for segment deletion by checking two possible segment file variants in deep store.
  /// Looks for the segment file in two formats:
  /// - Without extension (conventional naming)
  /// - With .tar.gz extension (used by minions in BaseMultipleSegmentsConversionExecutor)
  ///
  /// @param rawTableName name of the table containing the segment
  /// @param segmentId name of the segment
  /// @return URI of the existing segment file if found in either format, null if segment doesn't exist in either format
  ///         or if there are filesystem access errors
  @Nullable
  private URI getFileToDeleteURI(String rawTableName, String segmentId) {
    try {
      URI plainFileUri = URIUtils.getUri(_dataDir, rawTableName, URIUtils.encode(segmentId));
      PinotFS pinotFS = PinotFSFactory.create(plainFileUri.getScheme());

      // Check for plain segment file first
      if (pinotFS.exists(plainFileUri)) {
        return plainFileUri;
      }

      URI tarGzFileUri = URIUtils.getUri(_dataDir, rawTableName,
          URIUtils.encode(segmentId + TarCompressionUtils.TAR_GZ_FILE_EXTENSION));

      // Check for .tar.gz segment file
      if (pinotFS.exists(tarGzFileUri)) {
        return tarGzFileUri;
      }
      LOGGER.error("No file found for segment: {} in deep store", segmentId);
      return null;
    } catch (Exception e) {
      LOGGER.error("Caught exception while trying to find file for segment: {} in deep store", segmentId);
      return null;
    }
  }
  /// Removes aged deleted segments from the deleted directory using the default batch size.
  /// This method processes aged segments in batches to avoid overwhelming the system.
  ///
  /// @param leadControllerManager the lead controller manager to check if this controller is the leader for tables
  public void removeAgedDeletedSegments(LeadControllerManager leadControllerManager) {
    removeAgedDeletedSegments(leadControllerManager, NUM_AGED_SEGMENTS_TO_DELETE_PER_ATTEMPT);
  }

  /// Removes aged deleted segments from the deleted directory with a custom batch size.
  /// This method asynchronously deletes segments that have exceeded their retention period.
  /// Only the leader controller for each table will perform the deletion to avoid conflicts.
  ///
  /// @param leadControllerManager the lead controller manager to check if this controller is the leader for tables
  /// @param agedSegmentsDeletionBatchSize the maximum number of aged segments to process in a single batch
  public void removeAgedDeletedSegments(LeadControllerManager leadControllerManager,
      int agedSegmentsDeletionBatchSize) {
    if (_dataDir != null) {
      // Each root is swept independently.
      removeAgedDeletedFiles(leadControllerManager, agedSegmentsDeletionBatchSize, DELETED_SEGMENTS);
      removeAgedDeletedFiles(leadControllerManager, agedSegmentsDeletionBatchSize, DELETED_SEGMENTS_METADATA);
    } else {
      LOGGER.info("dataDir is not configured, won't delete any expired segments from deleted directory.");
    }
  }

  private void removeAgedDeletedFiles(LeadControllerManager leadControllerManager, int agedSegmentsDeletionBatchSize,
      String rootName) {
    URI deletedDirURI = URIUtils.getUri(_dataDir, rootName);
    PinotFS pinotFS = PinotFSFactory.create(deletedDirURI.getScheme());

    try {
      // Directly return when the deleted directory does not exist (nothing deleted yet)
      if (!pinotFS.exists(deletedDirURI)) {
        return;
      }

      if (!pinotFS.isDirectory(deletedDirURI)) {
        LOGGER.warn("Deleted segments URI: {} is not a directory", deletedDirURI);
        return;
      }

      // A live table named like the root owns this directory: its entries are live segments, not archived tables.
      if (isRootNameOfLiveTable(rootName)) {
        LOGGER.warn("A live table is named {}, skipping the sweep of {}", rootName, deletedDirURI);
        return;
      }

      String[] tableNameDirs = pinotFS.listFiles(deletedDirURI, false);
      if (tableNameDirs == null) {
        LOGGER.warn("Failed to list files from the deleted segments directory: {}", deletedDirURI);
        return;
      }

      // Clean the array of tableNameDirs by removing trailing slashes
      // This is crucial to fetch the right tableName from the uri
      for (int i = 0; i < tableNameDirs.length; i++) {
        if (tableNameDirs[i].endsWith(DELIMITER)) {
          tableNameDirs[i] = tableNameDirs[i].substring(0, tableNameDirs[i].length() - 1);
        }
      }

      for (String tableNameDir : tableNameDirs) {
        String tableName = URIUtils.getLastPart(tableNameDir);
        if (leadControllerManager.isLeaderForTable(tableName)) {
          // A failure on one table must not skip the tables after it.
          try {
            URI tableNameURI = URIUtils.getUri(deletedDirURI.toString(), URIUtils.encode(tableName));
            // Object stores list a plain file as an empty directory, which the empty-directory cleanup would delete.
            if (!pinotFS.isDirectory(tableNameURI)) {
              LOGGER.warn("Skipping non-directory entry: {} under: {}", tableNameURI, deletedDirURI);
              continue;
            }
            removeAgedFiles(pinotFS, tableNameURI, tableName, agedSegmentsDeletionBatchSize, true);
          } catch (Exception e) {
            LOGGER.error("Failed to remove aged deleted segments for table: {}", tableName, e);
          }
        }
      }
    } catch (IOException e) {
      LOGGER.error("Had trouble deleting directories: {}", deletedDirURI.toString(), e);
    }
  }

  /// Whether a live table's raw name equals `rootName`, which makes that archive root the table's own deep-store
  /// directory. Assumes a collision when the table config cannot be read, so nothing is swept or archived on a guess.
  private boolean isRootNameOfLiveTable(String rootName) {
    try {
      for (TableType tableType : TableType.values()) {
        String tableNameWithType = TableNameBuilder.forType(tableType).tableNameWithType(rootName);
        if (_propertyStore.exists(ZKMetadataProvider.constructPropertyStorePathForResourceConfig(tableNameWithType),
            AccessOption.PERSISTENT)) {
          return true;
        }
      }
      return false;
    } catch (Exception e) {
      LOGGER.warn("Failed to check whether a live table is named {}, assuming it is", rootName, e);
      return true;
    }
  }

  /// Deletes the files in `dirURI` whose retention has passed (at most `batchSize` per directory per call,
  /// asynchronously), or the directory itself when it is empty and `deleteIfEmpty` is set.
  private void removeAgedFiles(PinotFS pinotFS, URI dirURI, String tableName, int batchSize, boolean deleteIfEmpty)
      throws IOException {
    List<FileMetadata> targetFiles = pinotFS.listFilesWithMetadata(dirURI, false);
    if (targetFiles.isEmpty()) {
      if (!deleteIfEmpty) {
        return;
      }
      LOGGER.info("Deleting empty deleted segments directory: {} for table: {}", dirURI, tableName);
      try {
        if (!pinotFS.delete(dirURI, false)) {
          LOGGER.info("Could not delete deleted segments directory: {} for table: {}", dirURI, tableName);
        } else {
          LOGGER.info("Successfully deleted deleted segments directory: {} for table: {}", dirURI, tableName);
        }
      } catch (Exception e) {
        LOGGER.error("Exception occurred while deleting deleted segments directory: {} for table: {}", dirURI,
            tableName, e);
      }
      return;
    }
    int numFilesScheduledForDeletion = 0;
    List<URI> targetURIs = new ArrayList<>();
    for (FileMetadata targetFile : targetFiles) {
      // Some file system implementations also return the current directory itself; it must not be deleted here.
      if (targetFile.isDirectory()) {
        continue;
      }
      URI targetURI =
          URIUtils.getUri(dirURI.toString(), URIUtils.encode(URIUtils.getLastPart(targetFile.getFilePath())));
      long deletionTimeMs = getDeletionTimeMsFromFile(targetURI.toString(), targetFile.getLastModifiedTime());
      if (System.currentTimeMillis() >= deletionTimeMs) {
        numFilesScheduledForDeletion++;
        targetURIs.add(targetURI);
        if (numFilesScheduledForDeletion == batchSize) {
          LOGGER.info("Reached threshold of max aged segments to schedule for deletion per attempt. Scheduling "
              + "deletion of: {} segment files from directory: {}", numFilesScheduledForDeletion, dirURI);
          break;
        }
      }
    }
    try {
      if (numFilesScheduledForDeletion > 0) {
        LOGGER.info("Submitting request to delete: {} segment files from directory: {}", numFilesScheduledForDeletion,
            dirURI);
        _executorService.submit(() -> {
          try {
            long timeoutSeconds =
                Math.min(MAX_BATCH_DELETION_TIMEOUT_SECONDS, (long) OBJECT_DELETION_TIMEOUT * targetURIs.size());
            if (!deleteBatchWithTimeout(pinotFS, targetURIs, false, timeoutSeconds, TimeUnit.SECONDS)) {
              LOGGER.warn("Failed to delete aged segment files from table: {}", tableName);
            } else {
              LOGGER.info("Successfully deleted {} aged segment files from table: {}", targetURIs.size(), tableName);
            }
          } catch (Exception e) {
            LOGGER.error("Exception occurred while deleting aged segments for table: {} from path: {}", tableName,
                dirURI, e);
          }
        });
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to submit deletion task for segments in table: {} from path: {}", tableName, dirURI, e);
    }
  }

  private static boolean deleteBatchWithTimeout(PinotFS pinotFS, List<URI> targetURIs, boolean forceDelete,
      long timeout, TimeUnit timeUnit) {
    CompletableFuture<Boolean> deleteFuture = CompletableFuture.supplyAsync(() -> {
          try {
            return pinotFS.deleteBatch(targetURIs, forceDelete);
          } catch (Exception e) {
            LOGGER.warn("Failed to batch delete segments files", e);
            return false;
          }
        }
    );
    try {
      return deleteFuture.get(timeout, timeUnit);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      LOGGER.warn("Thread was interrupted while deleting resources", e);
      return false;
    } catch (TimeoutException e) {
      LOGGER.warn("Timeout occurred while deleting resource", e);
      return false;
    } catch (ExecutionException e) {
      LOGGER.warn("Exception occurred while deleting resource", e);
      return false;
    }
  }


  private String getRetentionSuffix(long deletedSegmentsRetentionMs) {
    return RETENTION_UNTIL_SEPARATOR + RETENTION_DATE_FORMAT.format(
        Instant.ofEpochMilli(System.currentTimeMillis() + deletedSegmentsRetentionMs));
  }

  private long getDeletionTimeMsFromFile(String targetFile, long lastModifiedTime) {
    String[] split = StringUtils.splitByWholeSeparator(targetFile, RETENTION_UNTIL_SEPARATOR);
    if (split.length == 2) {
      try {
        return LocalDateTime.parse(split[1], RETENTION_DATE_FORMAT).toInstant(ZoneOffset.UTC).toEpochMilli();
      } catch (Exception e) {
        LOGGER.warn("No retention suffix found for file: {}", targetFile);
      }
    }
    LOGGER.info("Fallback to using default cluster retention config: {} ms", _defaultDeletedSegmentsRetentionMs);
    return lastModifiedTime + _defaultDeletedSegmentsRetentionMs;
  }

  @Nullable
  public static Long getRetentionMsFromTableConfig(@Nullable TableConfig tableConfig) {
    if (tableConfig != null) {
      SegmentsValidationAndRetentionConfig validationConfig = tableConfig.getValidationConfig();
      if (!StringUtils.isEmpty(validationConfig.getDeletedSegmentsRetentionPeriod())) {
        try {
          return TimeUtils.convertPeriodToMillis(validationConfig.getDeletedSegmentsRetentionPeriod());
        } catch (Exception e) {
          LOGGER.warn("Unable to parse deleted segment retention config for table {}", tableConfig.getTableName(), e);
        }
      }
    }
    return null;
  }
}
