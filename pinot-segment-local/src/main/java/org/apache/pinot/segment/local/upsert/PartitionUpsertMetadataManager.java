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
package org.apache.pinot.segment.local.upsert;

import java.io.Closeable;
import java.util.List;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.spi.data.readers.GenericRow;


/// Manages the upsert metadata per partition.
///
/// For multiple records with the same comparison value (default to timestamp), the manager will preserve the latest
/// record based on the sequence number of the segment. If 2 records with the same comparison value are in the same
/// segment, the one with larger doc id will be preserved. Note that for tables with sorted column, the records will be
/// re-ordered when committing the segment, and we will use the re-ordered doc ids instead of the ingestion doc ids to
/// decide the record to preserve.
///
/// There will be short term inconsistency when updating the upsert metadata, but should be consistent after the
/// operation is done:
///
/// - When updating a new record, it first removes the doc id from the current location, then update the new location.
/// - When adding a new segment, it removes the doc ids from the current locations before the segment being added to
///   the RealtimeTableDataManager.
/// - When replacing an existing segment, after the record location being replaced with the new segment, the following
///   updates applied to the new segment's valid doc ids won't be reflected to the replaced segment's valid doc ids.
@ThreadSafe
public interface PartitionUpsertMetadataManager extends Closeable {

  UpsertContext getContext();

  /// Returns the primary key columns.
  List<String> getPrimaryKeyColumns();

  /// Initializes the upsert metadata for the given immutable segment.
  void addSegment(ImmutableSegment segment);

  /// Preload segments for the table partition. Segments can be added differently during preloading.
  /// TODO: Revisit this and see if we can use the same IndexLoadingConfig for all segments. Tier info might be
  ///       different for different segments.
  void preloadSegments(IndexLoadingConfig indexLoadingConfig);

  boolean isPreloading();

  /// Different from adding a segment, when preloading a segment, the upsert metadata may be updated more efficiently.
  /// Basically the upsert metadata can be directly updated for each primary key, without doing the more costly
  /// read-compare-update.
  void preloadSegment(ImmutableSegment segment);

  /// Updates the upsert metadata for a new consumed record in the given consuming segment.
  boolean addRecord(MutableSegment segment, RecordInfo recordInfo);

  /// Replaces the upsert metadata for the old segment with the new immutable segment.
  void replaceSegment(ImmutableSegment segment, IndexSegment oldSegment);

  /// Hands the upsert state of `oldSegment` over to `segment` without replaying its rows, when `segment` is a new copy
  /// of the same data, such as a reload that kept the local files. Returns `false`, having changed nothing, when the
  /// manager does not support it or cannot prove the two copies hold the same rows with the same tie inputs; the
  /// caller must then call [#replaceSegment]. On `true`, `segment` holds the bitmaps and record locations `oldSegment`
  /// held, `oldSegment` is no longer tracked, and the caller must make `segment` the only copy queries can acquire,
  /// without first exposing both copies together, since they share the same valid docs.
  default boolean tryReplaceSegmentInPlace(ImmutableSegment segment, IndexSegment oldSegment) {
    return false;
  }

  /// Returns true when replacing the given segment reverts its keys to their previous locations.
  default boolean shouldRevertMetadataOnInconsistency(IndexSegment oldSegment) {
    return false;
  }

  /// Removes the upsert metadata for the given segment.
  void removeSegment(IndexSegment segment);

  /// Returns the merged record when partial-upsert is enabled.
  GenericRow updateRecord(GenericRow record, RecordInfo recordInfo);

  /// Takes snapshot for all the tracked immutable segments when snapshot is enabled. For a REALTIME table, this method
  /// should be invoked before a new consuming segment starts consuming. For an OFFLINE table, it is invoked after a
  /// segment is added or replaced, once all the segments of the partition are loaded.
  void takeSnapshot();

  /// Takes a snapshot with the triggering consumer's startup context. Older implementations may ignore the context.
  default void takeSnapshot(String consumingSegmentName, String consumedUpToOffset) {
    takeSnapshot();
  }

  /// Returns what the last finished snapshot pass covered, or null if no pass has finished yet.
  @Nullable
  default SnapshotPass getLastSnapshotPass() {
    return null;
  }

  // Two replicas whose last passes are consistent and cover the same sealed segments, by name and data CRC, took their
  // snapshots from the same inputs, so those snapshots can be compared. Consistent means no segment was added,
  // replaced or removed while the pass ran, every changed segment got its snapshot file written, and no earlier
  // consuming segment was still waiting to be sealed. A later segment change either drops a segment's snapshot file or
  // leaves it alone, so the files left on disk stay as of the pass.
  record SnapshotPass(long segmentsCrc, int numSegments, boolean consistent, long finishedAtMs) {
  }

  /// Remove the expired primary keys from the metadata when TTL is enabled.
  void removeExpiredPrimaryKeys();

  /// Takes the snapshot and removes expired primary keys, in the order the TTL configs need. The consuming segment
  /// and its offset are null when no consuming segment asked for the snapshot.
  default void takeSnapshotAndRemoveExpiredPrimaryKeys(@Nullable String consumingSegmentName,
      @Nullable String consumedUpToOffset) {
    boolean metadataTTLEnabled = getContext().getMetadataTTL() > 0;
    if (!metadataTTLEnabled) {
      // deletedKeysTTL removal changes valid doc ids, so take the snapshot after it
      removeExpiredPrimaryKeys();
    }
    if (consumingSegmentName != null) {
      takeSnapshot(consumingSegmentName, consumedUpToOffset);
    } else {
      takeSnapshot();
    }
    if (metadataTTLEnabled) {
      // metadataTTL removal forgets keys, so persist their valid doc ids in the snapshot first. Out-of-TTL segments
      // restore their valid doc ids from the snapshot on load.
      removeExpiredPrimaryKeys();
    }
  }

  /// Takes the snapshot and removes expired primary keys when no consuming segment asked for the snapshot, e.g. on
  /// OFFLINE tables.
  default void takeSnapshotAndRemoveExpiredPrimaryKeys() {
    takeSnapshotAndRemoveExpiredPrimaryKeys(null, null);
  }

  /// Stops the metadata manager. After invoking this method, no access to the metadata will be accepted.
  void stop();

  /// Track segments for upsert view, and this method must be called before registering segment to the table manager,
  /// so that the segment is included in the upsert view before it becomes visible to the query.
  void trackSegmentForUpsertView(IndexSegment segment);

  /// Untrack segments for upsert view, and this method must be called when segment is to be destroyed, when the
  /// segment is not used by any queries. Untrack segment after unregistering the segment is not safe, as there may be
  /// ongoing queries that are still accessing the segment.
  void untrackSegmentForUpsertView(IndexSegment segment);

  /// Track newly added segments to get them included in the list of selected segments for queries to get a more
  /// complete upsert data view, e.g. the newly created consuming segment or newly uploaded immutable segments. Such
  /// segments can be processed by the server even before they get included in the broker's routing table.
  void trackNewlyAddedSegment(String segmentName);

  /// Returns the upsert view manager that maintains the per-segment queryable-doc-id snapshot for consistency-mode
  /// upsert tables, or null when consistency mode is not enabled for this partition.
  @Nullable
  UpsertViewManager getUpsertViewManager();
}
