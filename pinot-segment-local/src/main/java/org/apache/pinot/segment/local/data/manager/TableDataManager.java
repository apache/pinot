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
package org.apache.pinot.segment.local.data.manager;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.locks.Lock;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.helix.HelixManager;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.restlet.resources.SegmentErrorInfo;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.upsert.TableUpsertMetadataManager;
import org.apache.pinot.segment.local.utils.SegmentLocks;
import org.apache.pinot.segment.local.utils.SegmentOperationsThrottlerSet;
import org.apache.pinot.segment.local.utils.SegmentReloadSemaphore;
import org.apache.pinot.segment.local.utils.ServerReloadJobStatusCache;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.Schema;


/// The `TableDataManager` interface provides APIs to manage segments under a table.
@ThreadSafe
public interface TableDataManager {

  /// Initializes the table data manager. Should be called only once and before calling any other method.
  void init(InstanceDataManagerConfig instanceDataManagerConfig,
      HelixManager helixManager,
      SegmentLocks segmentLocks,
      TableConfig tableConfig,
      Schema schema,
      SegmentReloadSemaphore segmentReloadSemaphore,
      ExecutorService segmentReloadRefreshExecutor,
      @Nullable ExecutorService segmentPreloadExecutor,
      @Nullable Cache<Pair<String, String>, SegmentErrorInfo> errorCache,
      @Nullable SegmentOperationsThrottlerSet segmentOperationsThrottlerSet,
      boolean enableAsyncSegmentRefresh,
      ServerReloadJobStatusCache reloadJobStatusCache);

  /// Returns the instance id of the server.
  String getInstanceId();

  /// Returns the config for the instance data manager.
  InstanceDataManagerConfig getInstanceDataManagerConfig();

  /// Starts the table data manager. Should be called only once after table data manager gets initialized but before
  /// calling any other method.
  void start();

  /// Shuts down the table data manager. After calling shut down, no other method should be called.
  /// NOTE: Shut down might be called multiple times. The implementation should be able to handle that.
  void shutDown();

  boolean isShutDown();

  /// Returns the segment lock for a segment in the table.
  Lock getSegmentLock(String segmentName);

  /// Returns whether the segment is loaded in the table.
  boolean hasSegment(String segmentName);

  /// Adds a loaded immutable segment into the table.
  /// See [#addSegment(ImmutableSegment, SegmentZKMetadata)] for details.
  @VisibleForTesting
  default void addSegment(ImmutableSegment immutableSegment) {
    addSegment(immutableSegment, null);
  }

  /// Adds a loaded immutable segment into the table.
  ///
  /// If one segment already exists with the same name, replaces it with the new one.
  ///
  /// Ensures that reference count of the old segment (if replaced) is reduced by 1, so that the last user of the old
  /// segment (or the calling thread, if there are none) remove the segment.
  ///
  /// The new segment is added with reference count of 1, so that is never removed until a drop command comes through.
  ///
  /// Segment ZK metadata might not be available when replacing a CONSUMING segment with the locally sealed one or
  /// invoked from tests.
  ///
  /// NOTE: This method is not designed to be directly used by the production code, but can be handy to set up tests.
  @VisibleForTesting
  void addSegment(ImmutableSegment immutableSegment, @Nullable SegmentZKMetadata zkMetadata);

  /// Adds an ONLINE segment into a table.
  /// This method is triggered by state transition to ONLINE state.
  /// If the segment is already loaded:
  /// - If the segment is a consuming segment, it will be transitioned to immutable segment (consuming segment commit).
  /// - If the segment is already an immutable segment, replace it if its CRC doesn't match the ZK metadata.
  void addOnlineSegment(String segmentName)
      throws Exception;

  /// Adds a new ONLINE segment that is not already loaded.
  /// NOTE: This method is part of the implementation detail of [#addOnlineSegment(String)].
  void addNewOnlineSegment(SegmentZKMetadata zkMetadata, IndexLoadingConfig indexLoadingConfig)
      throws Exception;

  /// Tries to load a segment from local disk. Segment load might fail for various reasons: segment doesn't exist on
  /// local disk; local segment contains different CRC with ZK metadata; local data got corrupted; etc.
  /// NOTE: This method is part of the implementation detail of [#addOnlineSegment(String)].
  ///
  /// @return true if the segment is loaded successfully from local disk; false otherwise.
  /// @throws RuntimeException if the local segment is reprocessed in a copy, and the copy cannot be made or
  ///         reprocessed, or the result cannot be made durable ([java.io.UncheckedIOException]). The local segment is
  ///         kept as it was rather than being replaced by a download, as it may hold server-local state, such as the
  ///         upsert validDocIds snapshot.
  boolean tryLoadExistingSegment(SegmentZKMetadata zkMetadata, IndexLoadingConfig indexLoadingConfig);

  /// Check if reload is needed for any of the segments of a table
  /// @return true if reload is needed for any of the segments and false otherwise
  boolean needReloadSegments()
      throws Exception;

  /// Downloads a segment and loads it into the table.
  /// NOTE: This method is part of the implementation detail of [#addOnlineSegment(String)].
  void downloadAndLoadSegment(SegmentZKMetadata zkMetadata, IndexLoadingConfig indexLoadingConfig)
      throws Exception;

  /// Adds an CONSUMING segment into a REALTIME table.
  /// This method is triggered by state transition to CONSUMING state.
  void addConsumingSegment(String segmentName)
      throws Exception;

  /// Replaces an already loaded segment in a table if the segment has been overridden in the deep store (CRC mismatch).
  /// This method is triggered by a custom message (NOT state transition), and the target segment should be in ONLINE
  /// state.
  void replaceSegment(String segmentName)
      throws Exception;

  /// Offloads a segment from table but not dropping its data from server.
  /// This method is triggered by state transition to OFFLINE state.
  void offloadSegment(String segmentName)
      throws Exception;

  /// Offloads a segment from table like the method [#offloadSegment(String)], but this method doesn't take
  /// segment lock internally to allow separate threads to manage segment offloading w/o the risk of deadlocks.
  void offloadSegmentUnsafe(String segmentName)
      throws Exception;

  /// Deletes a segment from this table — offloads it if currently loaded, then removes its on-disk data (the
  /// per-segment directory and any tier-specific artefacts).
  void deleteSegment(String segmentName)
      throws Exception;

  /// Reloads an existing immutable segment for the table, which can be an OFFLINE or REALTIME table.
  /// A new segment may be downloaded if the local one has a different CRC; or can be forced to download if
  /// `forceDownload` flag is true.
  /// This operation is conducted within a failure handling framework and made transparent to ongoing queries, because
  /// the segment is in online serving state.
  default void reloadSegment(String segmentName, boolean forceDownload, String reloadJobId)
      throws Exception {
    reloadSegment(segmentName, forceDownload, false, reloadJobId);
  }

  /// Same as [#reloadSegment(String, boolean, String)], but when `onlyIfNeeded` is true (and `forceDownload` is false)
  /// the segment is skipped if its loaded copy is already up to date: same CRC as ZK, already on the target tier, and
  /// no preprocessing needed under the current table config and schema. Consuming segments are always skipped in this
  /// mode. Skipped segments are recorded in the reload job status and reported as successful.
  ///
  /// This does not cover settings that only take effect when a segment is loaded (e.g. read mode or tier storage
  /// properties) or rebuilding derived state such as upsert metadata; a full reload is still needed for those.
  default void reloadSegment(String segmentName, boolean forceDownload, boolean onlyIfNeeded, String reloadJobId)
      throws Exception {
    reloadSegment(segmentName, forceDownload, onlyIfNeeded, false, reloadJobId);
  }

  /// Same as [#reloadSegment(String, boolean, boolean, String)], but when `repair` is true an upsert table rebuilds the
  /// segment's upsert metadata from its rows instead of keeping it, and `onlyIfNeeded` is ignored.
  void reloadSegment(String segmentName, boolean forceDownload, boolean onlyIfNeeded, boolean repair,
      String reloadJobId)
      throws Exception;

  /// Reloads all segments.
  default void reloadAllSegments(boolean forceDownload, String reloadJobId)
      throws Exception {
    reloadAllSegments(forceDownload, false, reloadJobId);
  }

  /// Reloads all segments, skipping up-to-date ones when `onlyIfNeeded` is true. See
  /// [#reloadSegment(String, boolean, boolean, String)].
  default void reloadAllSegments(boolean forceDownload, boolean onlyIfNeeded, String reloadJobId)
      throws Exception {
    reloadAllSegments(forceDownload, onlyIfNeeded, false, reloadJobId);
  }

  /// Reloads all segments. See [#reloadSegment(String, boolean, boolean, boolean, String)].
  void reloadAllSegments(boolean forceDownload, boolean onlyIfNeeded, boolean repair, String reloadJobId)
      throws Exception;

  /// Reloads a list of segments.
  default void reloadSegments(List<String> segmentNames, boolean forceDownload, String reloadJobId)
      throws Exception {
    reloadSegments(segmentNames, forceDownload, false, reloadJobId);
  }

  /// Reloads a list of segments, skipping up-to-date ones when `onlyIfNeeded` is true. See
  /// [#reloadSegment(String, boolean, boolean, String)].
  default void reloadSegments(List<String> segmentNames, boolean forceDownload, boolean onlyIfNeeded,
      String reloadJobId)
      throws Exception {
    reloadSegments(segmentNames, forceDownload, onlyIfNeeded, false, reloadJobId);
  }

  /// Reloads a list of segments. See [#reloadSegment(String, boolean, boolean, boolean, String)].
  void reloadSegments(List<String> segmentNames, boolean forceDownload, boolean onlyIfNeeded, boolean repair,
      String reloadJobId)
      throws Exception;

  /// Get the segment data directory, considering the segment tier if provided.
  File getSegmentDataDir(String segmentName, @Nullable String segmentTier, TableConfig tableConfig);

  /// Returns true if the segment was deleted in the last few minutes.
  boolean isSegmentDeletedRecently(String segmentName);

  boolean isDeleted();

  void setDeleted(boolean deleted);

  /// Acquires all segments of the table.
  ///
  /// It is the caller's responsibility to return the segments by calling [#releaseSegment(SegmentDataManager)].
  ///
  /// @return List of segment data managers
  List<SegmentDataManager> acquireAllSegments();

  /// Acquires the segments with the given segment names.
  ///
  /// It is the caller's responsibility to return the segments by calling [#releaseSegment(SegmentDataManager)].
  /// This method may return some recently deleted segments in missingSegments. The caller can identify those segments
  /// by using [#isSegmentDeletedRecently(String)].
  ///
  /// @param segmentNames List of names of the segment to acquire
  /// @param missingSegments Holder for segments unable to be acquired
  /// @return List of segment data managers
  List<SegmentDataManager> acquireSegments(List<String> segmentNames, List<String> missingSegments);

  default List<SegmentDataManager> acquireSegments(List<String> segmentNames,
      @Nullable List<String> optionalSegmentNames, List<String> missingSegments) {
    return acquireSegments(segmentNames, missingSegments);
  }

  /// Acquires the segments with the given segment name.
  ///
  /// It is the caller's responsibility to return the segments by calling [#releaseSegment(SegmentDataManager)].
  ///
  /// @param segmentName Name of the segment to acquire
  /// @return Segment data manager with the given name, or `null` if no segment matches the name
  @Nullable
  SegmentDataManager acquireSegment(String segmentName);

  /// Releases the acquired segment.
  ///
  /// @param segmentDataManager Segment data manager
  void releaseSegment(SegmentDataManager segmentDataManager);

  /// Copies the files of a loaded immutable segment into `dest`. See [ImmutableSegmentImpl#copyTo(File)].
  ///
  /// Holds the segment lock and a reference to the segment for the whole copy, so the segment's files do not change
  /// and the segment is not destroyed while they are read. The lock is taken first, the same order as a reload, so the
  /// acquired segment is the one whose files are copied. This waits for any reload of the segment to finish, and the
  /// segment's upsert doc ids snapshot is not written during the copy.
  ///
  /// @param segmentName Name of the segment to copy
  /// @param dest the destination directory, which must not exist yet. It is deleted if the copy fails.
  /// @throws IllegalStateException if the segment is not loaded, is not an immutable segment, or cannot be copied
  default void copySegment(String segmentName, File dest)
      throws Exception {
    Lock segmentLock = getSegmentLock(segmentName);
    segmentLock.lock();
    try {
      SegmentDataManager segmentDataManager = acquireSegment(segmentName);
      Preconditions.checkState(segmentDataManager != null, "Segment: %s is not loaded", segmentName);
      try {
        IndexSegment segment = segmentDataManager.getSegment();
        if (!(segment instanceof ImmutableSegmentImpl immutableSegment)) {
          throw new IllegalStateException(
              "Segment: " + segmentName + " is not an immutable segment: " + segment.getClass().getSimpleName());
        }
        immutableSegment.copyTo(dest);
      } finally {
        releaseSegment(segmentDataManager);
      }
    } finally {
      segmentLock.unlock();
    }
  }

  /// Returns the number of segments managed by this instance.
  int getNumSegments();

  /// Returns the table name managed by this instance.
  String getTableName();

  /// Returns the dir which contains the data segments.
  File getTableDataDir();

  /// Returns helixManager that is used to find out the segments to preload.
  HelixManager getHelixManager();

  /// Returns segmentPreloadExecutor that is used when to preload segments in parallel.
  ExecutorService getSegmentPreloadExecutor();

  /// Add error related to segment, if any. The implementation
  /// is expected to cache last 'N' errors for the table, related to
  /// segment transitions.
  void addSegmentError(String segmentName, SegmentErrorInfo segmentErrorInfo);

  /// Returns a list of segment errors that were encountered
  /// and cached.
  ///
  /// @return List of [SegmentErrorInfo]
  Map<String, SegmentErrorInfo> getSegmentErrors();

  /// Get more context for the selected segments for query execution, e.g. getting the validDocIds bitmaps for segments
  /// in upsert tables. This method allows contexts of many segments to be obtained together, making it easier to
  /// ensure data consistency across those segments if needed.
  List<SegmentContext> getSegmentContexts(List<IndexSegment> selectedSegments, Map<String, String> queryOptions);

  /// Fetches the segment ZK metadata for the given segment.
  SegmentZKMetadata fetchZKMetadata(String segmentName);

  /// Fetches the table config and schema for the table from ZK, then construct the index loading config with them.
  /// The fetched table config and schema are then cached in the table data manager, and should not be modified. The
  /// cache is used mainly for query time access of table config and schema without accessing ZK.
  IndexLoadingConfig fetchIndexLoadingConfig();

  /// Returns the cached latest [TableConfig] and [Schema] pair for the table. The cache is refreshed when
  /// invoking [#fetchIndexLoadingConfig()] or [#updateCachedTableConfigAndSchema(TableConfig, Schema)], and
  /// should not be modified. We cache them as a pair to ensure they are updated at once to avoid race conditions.
  Pair<TableConfig, Schema> getCachedTableConfigAndSchema();

  /// Update the table config and schema for the table in cache.
  void updateCachedTableConfigAndSchema(TableConfig config, Schema schema);

  /// Callback invoked when the table config or schema has actually changed (e.g. when a table config / schema refresh
  /// is delivered out of band, separate from any segment state transition or reload). This is distinct from
  /// [#fetchIndexLoadingConfig()], which is also called incidentally during state transitions and reloads merely
  /// to obtain the index loading config; this callback is invoked only on a genuine config/schema change.
  ///
  /// The default implementation refreshes the cached table config and schema (by fetching them from ZK), which
  /// preserves the historical behavior of the refresh path. Implementations that need to react to a config/schema
  /// change beyond refreshing the cache should override this method and additionally invoke `super`, or the
  /// default, to keep the cache refreshed.
  default void onTableConfigOrSchemaRefresh() {
    fetchIndexLoadingConfig();
  }

  /// Interface to handle segment state transitions from CONSUMING to DROPPED
  ///
  /// @param segmentNameStr name of segment for which the state change is being handled
  default void onConsumingToDropped(String segmentNameStr) {
  }

  /// Interface to handle segment state transitions from CONSUMING to OFFLINE
  ///
  /// @param segmentNameStr name of segment for which the state change is being handled
  default void onConsumingToOffline(String segmentNameStr) {
  }

  /// Return list of segment names that are stale along with reason.
  ///
  /// @return List of [StaleSegment] with segment names and reason why it is stale
  List<StaleSegment> getStaleSegments();

  /// Returns whether upsert is enabled for this table.
  default boolean isUpsertEnabled() {
    return false;
  }

  /// Returns the table upsert metadata manager if upsert is enabled, null otherwise.
  @Nullable
  default TableUpsertMetadataManager getTableUpsertMetadataManager() {
    return null;
  }

  /// Returns a mapping of partition id to primary key count. Supports both upsert and dedup enabled tables.
  default Map<Integer, Long> getPartitionToPrimaryKeyCount() {
    return Map.of();
  }
}
