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

import com.google.common.annotations.VisibleForTesting;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import javax.annotation.Nullable;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// This class is used to provide the specified consistency mode for upsert table by tracking the segments and
/// synchronizing the accesses to the validDocIds of those tracked segments properly. Two consistency modes are
/// supported currently:
/// - SYNC mode, the upsert threads take the WLock when the upsert involves two segments' bitmaps; and the query
/// threads take the RLock when getting bitmaps for all its selected segments.
/// - SNAPSHOT mode, the query threads don't need to take lock when getting bitmaps for all its selected segments, as
/// the query threads access a copy of bitmaps that are kept updated by upsert thread periodically. But the query
/// thread can specify a freshness threshold query option to refresh the bitmap copies if not fresh enough.
public class UpsertViewManager {
  public static final long DEFAULT_NEW_SEGMENT_TRACKING_TIME_MS = 10000;
  private static final Logger LOGGER = LoggerFactory.getLogger(UpsertViewManager.class);
  private final UpsertConfig.ConsistencyMode _consistencyMode;

  // NOTE that we can't reuse _trackedSegments map in BasePartitionUpsertMetadataManager, as it doesn't track all
  // segments like those out of the metadata TTL, and it's called after adding segments to the table manager so the
  // new segments become queryable before upsert view can get updated. So we use a separate map to track the segments
  // properly. Besides, updating the set of tracked segments must be synchronized with queries getting segment
  // contexts, so the need of the R/W lock.
  private final ReadWriteLock _trackedSegmentsLock = new ReentrantReadWriteLock();
  private final Set<IndexSegment> _trackedSegments = ConcurrentHashMap.newKeySet();

  // Updating and accessing segments' validDocIds bitmaps are synchronized with a separate R/W lock for clarity.
  // The query threads always get _upsertViewTrackedSegmentsLock then _upsertViewSegmentDocIdsLock to avoid deadlock.
  // And the upsert threads never nest the two locks.
  private final ReadWriteLock _upsertViewLock = new ReentrantReadWriteLock();
  // When a segment has no delete column, the same MutableRoaringBitmap instance is stored in both maps below
  // (see doBatchRefreshUpsertView) to avoid cloning it twice; never mutate a bitmap read from either map in place.
  private volatile Map<IndexSegment, MutableRoaringBitmap> _segmentQueryableDocIdsMap;
  // Refreshed alongside _segmentQueryableDocIdsMap in the same locked pass, so skipUpsertDelete queries and pruning
  // can read a consistent cut lock-free instead of taking the write lock per call.
  private volatile Map<IndexSegment, MutableRoaringBitmap> _segmentValidDocIdsMap;

  // For SNAPSHOT mode, track segments that get new updates since last refresh to reduce the overhead of refreshing.
  private final Set<IndexSegment> _updatedSegmentsSinceLastRefresh = ConcurrentHashMap.newKeySet();
  // For SNAPSHOT mode, each live copy of a segment replaced in place maps to one shared set of all its live copies.
  // They share their bitmap objects, so an update made through any copy marks all of them: queries may still acquire
  // an older copy, even across two reloads, while writers already resolve the newest one. A copy leaves the set when
  // it is untracked. Changed only under the write lock of _trackedSegmentsLock.
  private final Map<IndexSegment, Set<IndexSegment>> _inPlaceReplacedCopies = new ConcurrentHashMap<>();
  private volatile long _lastUpsertViewRefreshTimeMs = 0;
  private final long _upsertViewRefreshIntervalMs;

  public UpsertViewManager(UpsertConfig.ConsistencyMode consistencyMode, UpsertContext context) {
    _consistencyMode = consistencyMode;
    _upsertViewRefreshIntervalMs = context.getUpsertViewRefreshIntervalMs();
  }

  public void replaceDocId(IndexSegment newSegment, ThreadSafeMutableRoaringBitmap validDocIds,
      ThreadSafeMutableRoaringBitmap queryableDocIds, IndexSegment oldSegment, int oldDocId, int newDocId,
      RecordInfo recordInfo) {
    if (_consistencyMode == UpsertConfig.ConsistencyMode.SYNC) {
      _upsertViewLock.writeLock().lock();
      try {
        UpsertUtils.doRemoveDocId(oldSegment, oldDocId);
        UpsertUtils.doAddDocId(validDocIds, queryableDocIds, newDocId, recordInfo);
        return;
      } finally {
        _upsertViewLock.writeLock().unlock();
      }
    }
    // For SNAPSHOT mode, take read lock to sync with the batch refresh.
    _upsertViewLock.readLock().lock();
    try {
      UpsertUtils.doRemoveDocId(oldSegment, oldDocId);
      UpsertUtils.doAddDocId(validDocIds, queryableDocIds, newDocId, recordInfo);
      markUpdated(newSegment);
      markUpdated(oldSegment);
    } finally {
      _upsertViewLock.readLock().unlock();
      // Batch refresh takes WLock. Do it outside RLock for clarity. The R/W lock ensures that only one thread
      // can refresh the bitmaps. The other threads that are about to update the bitmaps will be blocked until
      // refreshing is done.
      doBatchRefreshUpsertView(_upsertViewRefreshIntervalMs, false);
    }
  }

  public void replaceDocId(IndexSegment segment, ThreadSafeMutableRoaringBitmap validDocIds,
      ThreadSafeMutableRoaringBitmap queryableDocIds, int oldDocId, int newDocId, RecordInfo recordInfo) {
    if (_consistencyMode == UpsertConfig.ConsistencyMode.SYNC) {
      UpsertUtils.doReplaceDocId(validDocIds, queryableDocIds, oldDocId, newDocId, recordInfo);
      return;
    }
    // For SNAPSHOT mode, take read lock to sync with the batch refresh.
    _upsertViewLock.readLock().lock();
    try {
      UpsertUtils.doReplaceDocId(validDocIds, queryableDocIds, oldDocId, newDocId, recordInfo);
      markUpdated(segment);
    } finally {
      _upsertViewLock.readLock().unlock();
      // Batch refresh takes WLock. Do it outside RLock for clarity.
      doBatchRefreshUpsertView(_upsertViewRefreshIntervalMs, false);
    }
  }

  public void addDocId(IndexSegment segment, ThreadSafeMutableRoaringBitmap validDocIds,
      ThreadSafeMutableRoaringBitmap queryableDocIds, int docId, RecordInfo recordInfo) {
    if (_consistencyMode == UpsertConfig.ConsistencyMode.SYNC) {
      UpsertUtils.doAddDocId(validDocIds, queryableDocIds, docId, recordInfo);
      return;
    }
    // For SNAPSHOT mode, take read lock to sync with the batch refresh.
    _upsertViewLock.readLock().lock();
    try {
      UpsertUtils.doAddDocId(validDocIds, queryableDocIds, docId, recordInfo);
      markUpdated(segment);
    } finally {
      _upsertViewLock.readLock().unlock();
      // Batch refresh takes WLock. Do it outside RLock for clarity.
      doBatchRefreshUpsertView(_upsertViewRefreshIntervalMs, false);
    }
  }

  public void removeDocId(IndexSegment segment, int docId) {
    if (_consistencyMode == UpsertConfig.ConsistencyMode.SYNC) {
      UpsertUtils.doRemoveDocId(segment, docId);
      return;
    }
    // For SNAPSHOT mode, take read lock to sync with the batch refresh.
    _upsertViewLock.readLock().lock();
    try {
      UpsertUtils.doRemoveDocId(segment, docId);
      markUpdated(segment);
    } finally {
      _upsertViewLock.readLock().unlock();
      // Batch refresh takes WLock. Do it outside RLock for clarity.
      doBatchRefreshUpsertView(_upsertViewRefreshIntervalMs, false);
    }
  }

  /// Marks a segment for the next view refresh after a change made to its bitmaps through another copy. Only SNAPSHOT
  /// mode keeps marks, and the mark is taken under the view read lock like the bitmap updates.
  public void markUpdatedUnderViewLock(IndexSegment segment) {
    if (_consistencyMode != UpsertConfig.ConsistencyMode.SNAPSHOT) {
      return;
    }
    _upsertViewLock.readLock().lock();
    try {
      markUpdated(segment);
    } finally {
      _upsertViewLock.readLock().unlock();
      doBatchRefreshUpsertView(_upsertViewRefreshIntervalMs, false);
    }
  }

  private void markUpdated(IndexSegment segment) {
    _updatedSegmentsSinceLastRefresh.add(segment);
    if (!_inPlaceReplacedCopies.isEmpty()) {
      Set<IndexSegment> copies = _inPlaceReplacedCopies.get(segment);
      if (copies != null) {
        _updatedSegmentsSinceLastRefresh.addAll(copies);
      }
    }
  }

  /// Joins the new copy of a segment replaced in place to the old copy's live copies, before writers can resolve the
  /// new copy, so an update made through any copy refreshes the view of all of them until each is untracked.
  public void trackInPlaceReplacement(IndexSegment oldSegment, IndexSegment newSegment) {
    if (_consistencyMode != UpsertConfig.ConsistencyMode.SNAPSHOT) {
      return;
    }
    _trackedSegmentsLock.writeLock().lock();
    try {
      Set<IndexSegment> copies = _inPlaceReplacedCopies.computeIfAbsent(oldSegment, segment -> {
        Set<IndexSegment> newCopies = ConcurrentHashMap.newKeySet();
        newCopies.add(segment);
        return newCopies;
      });
      copies.add(newSegment);
      _inPlaceReplacedCopies.put(newSegment, copies);
    } finally {
      _trackedSegmentsLock.writeLock().unlock();
    }
  }

  /// Drops the new copy of a segment whose in place replace was declined.
  public void untrackInPlaceReplacement(IndexSegment oldSegment, IndexSegment newSegment) {
    _trackedSegmentsLock.writeLock().lock();
    try {
      removeInPlaceReplacedCopy(newSegment);
    } finally {
      _trackedSegmentsLock.writeLock().unlock();
    }
  }

  // Called with the write lock of _trackedSegmentsLock held
  private void removeInPlaceReplacedCopy(IndexSegment segment) {
    Set<IndexSegment> copies = _inPlaceReplacedCopies.remove(segment);
    if (copies == null) {
      return;
    }
    copies.remove(segment);
    if (copies.size() <= 1) {
      for (IndexSegment copy : copies) {
        _inPlaceReplacedCopies.remove(copy, copies);
      }
    }
  }

  /// Use the segmentContexts to collect the contexts for selected segments. Reuse the segmentContext object if
  /// present, to avoid overwriting the contexts specified at the others places.
  public void setSegmentContexts(List<SegmentContext> segmentContexts, Map<String, String> queryOptions) {
    boolean skipUpsertDelete = QueryOptionsUtils.isSkipUpsertDelete(queryOptions);
    if (_consistencyMode == UpsertConfig.ConsistencyMode.SYNC) {
      _upsertViewLock.readLock().lock();
      try {
        setSegmentContexts(segmentContexts, skipUpsertDelete);
        return;
      } finally {
        _upsertViewLock.readLock().unlock();
      }
    }
    // If batch refresh is enabled, the copy of bitmaps is kept updated and ready to use for a consistent view.
    // The locking between query threads and upsert threads can be avoided when using batch refresh.
    // Besides, queries can share the copy of bitmaps, w/o cloning the bitmaps by every single query.
    // If query has specified a need for certain freshness, check the view and refresh it as needed.
    // When refreshing the copy of map, we need to take the WLock so only one thread is refreshing view.
    long upsertViewFreshnessMs =
        Math.min(QueryOptionsUtils.getUpsertViewFreshnessMs(queryOptions), _upsertViewRefreshIntervalMs);
    if (upsertViewFreshnessMs < 0) {
      upsertViewFreshnessMs = _upsertViewRefreshIntervalMs;
    }
    doBatchRefreshUpsertView(upsertViewFreshnessMs, false);
    Map<IndexSegment, MutableRoaringBitmap> currentUpsertView =
        skipUpsertDelete ? _segmentValidDocIdsMap : _segmentQueryableDocIdsMap;
    for (SegmentContext segmentContext : segmentContexts) {
      IndexSegment segment = segmentContext.getIndexSegment();
      MutableRoaringBitmap segmentView = currentUpsertView.get(segment);
      if (segmentView != null) {
        segmentContext.setDocIdsSnapshot(segmentView);
      }
    }
  }

  private void setSegmentContexts(List<SegmentContext> segmentContexts, boolean skipUpsertDelete) {
    for (SegmentContext segmentContext : segmentContexts) {
      IndexSegment segment = segmentContext.getIndexSegment();
      if (_trackedSegments.contains(segment)) {
        segmentContext.setDocIdsSnapshot(skipUpsertDelete
            ? UpsertUtils.getValidDocIdsSnapshotFromSegment(segment, true)
            : UpsertUtils.getQueryableDocIdsSnapshotFromSegment(segment, true));
      }
    }
  }

  private boolean skipUpsertViewRefresh(long upsertViewFreshnessMs) {
    if (upsertViewFreshnessMs < 0) {
      return true;
    }
    return _lastUpsertViewRefreshTimeMs + upsertViewFreshnessMs > System.currentTimeMillis();
  }

  @VisibleForTesting
  void doBatchRefreshUpsertView(long upsertViewFreshnessMs, boolean forceRefresh) {
    // Always refresh if either view is still empty. The two maps are swapped in via two separate volatile writes,
    // not one atomic publish, so a concurrent reader can observe _segmentValidDocIdsMap up to one refresh behind
    // _segmentQueryableDocIdsMap; this is self-correcting next cycle and no caller combines both maps at once.
    if (!forceRefresh && skipUpsertViewRefresh(upsertViewFreshnessMs) && _segmentQueryableDocIdsMap != null
        && _segmentValidDocIdsMap != null) {
      return;
    }
    _upsertViewLock.writeLock().lock();
    try {
      // Check again with lock, and always refresh if either view is still empty.
      Map<IndexSegment, MutableRoaringBitmap> queryableDocIds = _segmentQueryableDocIdsMap;
      Map<IndexSegment, MutableRoaringBitmap> validDocs = _segmentValidDocIdsMap;
      if (!forceRefresh && skipUpsertViewRefresh(upsertViewFreshnessMs) && queryableDocIds != null
          && validDocs != null) {
        return;
      }
      if (LOGGER.isDebugEnabled()) {
        if (queryableDocIds == null) {
          LOGGER.debug("Current upsert view is still null");
        } else {
          queryableDocIds.forEach(
              (segment, bitmap) -> LOGGER.debug("Current upsert view of segment: {}, type: {}, total: {}, valid: {}",
                  segment.getSegmentName(), (segment instanceof ImmutableSegment ? "imm" : "mut"),
                  segment.getSegmentMetadata().getTotalDocs(), bitmap.getCardinality()));
        }
      }
      Map<IndexSegment, MutableRoaringBitmap> updatedQueryable = new HashMap<>();
      Map<IndexSegment, MutableRoaringBitmap> updatedValid = new HashMap<>();
      for (IndexSegment segment : _trackedSegments) {
        // Update bitmap for segment updated since last refresh or not in the view yet. This also handles segments
        // that are tracked by _trackedSegments but not by _updatedSegmentsSinceLastRefresh, like those didn't update
        // any bitmaps as their docs simply lost all the upsert comparisons with the existing docs.
        if (queryableDocIds == null || queryableDocIds.get(segment) == null
            || _updatedSegmentsSinceLastRefresh.contains(segment)) {
          MutableRoaringBitmap validSnapshot = UpsertUtils.getValidDocIdsSnapshotFromSegment(segment, true);
          updatedValid.put(segment, validSnapshot);
          // Without delete enabled, queryable docs equal valid docs; reuse the clone instead of cloning twice.
          updatedQueryable.put(segment, segment.getQueryableDocIds() != null
              ? UpsertUtils.getQueryableDocIdsSnapshotFromSegment(segment, true) : validSnapshot);
          if (LOGGER.isDebugEnabled()) {
            LOGGER.debug("Update upsert view of segment: {}, type: {}, total: {}, valid: {}, reason: {}",
                segment.getSegmentName(), (segment instanceof ImmutableSegment ? "imm" : "mut"),
                segment.getSegmentMetadata().getTotalDocs(), updatedQueryable.get(segment).getCardinality(),
                queryableDocIds == null || queryableDocIds.get(segment) == null ? "no view yet" : "bitmap updated");
          }
        } else {
          updatedQueryable.put(segment, queryableDocIds.get(segment));
          updatedValid.put(segment, validDocs.get(segment));
        }
      }
      // Swap in the new consistent set of bitmaps.
      if (LOGGER.isDebugEnabled()) {
        updatedQueryable.forEach(
            (segment, bitmap) -> LOGGER.debug("Updated upsert view of segment: {}, type: {}, total: {}, valid: {}",
                segment.getSegmentName(), (segment instanceof ImmutableSegment ? "imm" : "mut"),
                segment.getSegmentMetadata().getTotalDocs(), bitmap.getCardinality()));
      }
      _segmentQueryableDocIdsMap = updatedQueryable;
      _segmentValidDocIdsMap = updatedValid;
      _updatedSegmentsSinceLastRefresh.clear();
      _lastUpsertViewRefreshTimeMs = System.currentTimeMillis();
    } finally {
      _upsertViewLock.writeLock().unlock();
    }
  }

  public void lockTrackedSegments() {
    _trackedSegmentsLock.readLock().lock();
  }

  public void unlockTrackedSegments() {
    _trackedSegmentsLock.readLock().unlock();
  }

  public void trackSegment(IndexSegment segment) {
    _trackedSegmentsLock.writeLock().lock();
    try {
      _trackedSegments.add(segment);
      if (_consistencyMode == UpsertConfig.ConsistencyMode.SNAPSHOT) {
        // Note: it's possible the segment is already tracked and the _trackedSegments doesn't really change here. But
        // we should force to refresh the upsert view to include the latest bitmaps of the segments. This is
        // important to fix a subtle race condition when commiting mutable segment. During segment replacement, the
        // queries can access both mutable and immutable segments. But as replacement is done, the new queries can
        // only access the immutable segment, thus require latest bitmap of the segment in the upsert view.
        // It's required to refresh with _trackedSegmentsLock so queries are blocked until upsert view is updated.
        doBatchRefreshUpsertView(0, true);
      }
    } finally {
      _trackedSegmentsLock.writeLock().unlock();
    }
  }

  public void untrackSegment(IndexSegment segment) {
    _trackedSegmentsLock.writeLock().lock();
    try {
      _trackedSegments.remove(segment);
      removeInPlaceReplacedCopy(segment);
      // No need to eagerly refresh the upsert view for SNAPSHOT mode when untracking a segment, as the untracked
      // segment won't be used by any new queries, thus it can be removed when next refresh happens later.
    } finally {
      _trackedSegmentsLock.writeLock().unlock();
    }
  }

  @VisibleForTesting
  Map<IndexSegment, Set<IndexSegment>> getInPlaceReplacedCopies() {
    return _inPlaceReplacedCopies;
  }

  @VisibleForTesting
  Map<IndexSegment, MutableRoaringBitmap> getSegmentQueryableDocIdsMap() {
    return _segmentQueryableDocIdsMap;
  }

  @VisibleForTesting
  Map<IndexSegment, MutableRoaringBitmap> getSegmentValidDocIdsMap() {
    return _segmentValidDocIdsMap;
  }

  // Returns the queryable doc-id snapshot for the given segment from the most recent refresh, or
  // null if no refresh has happened yet or the segment is not in the current view.
  @Nullable
  public MutableRoaringBitmap getQueryableDocIdsSnapshot(IndexSegment segment) {
    Map<IndexSegment, MutableRoaringBitmap> view = _segmentQueryableDocIdsMap;
    return view == null ? null : view.get(segment);
  }

  // Same as getQueryableDocIdsSnapshot, but from the valid-docs (tombstones included) cache.
  @Nullable
  public MutableRoaringBitmap getValidDocIdsSnapshot(IndexSegment segment) {
    Map<IndexSegment, MutableRoaringBitmap> view = _segmentValidDocIdsMap;
    return view == null ? null : view.get(segment);
  }

  @VisibleForTesting
  Set<IndexSegment> getUpdatedSegmentsSinceLastRefresh() {
    return _updatedSegmentsSinceLastRefresh;
  }

  @VisibleForTesting
  Set<IndexSegment> getTrackedSegments() {
    return _trackedSegments;
  }
}
