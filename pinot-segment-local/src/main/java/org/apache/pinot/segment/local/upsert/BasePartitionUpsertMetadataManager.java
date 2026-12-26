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
import com.google.common.base.Preconditions;
import com.google.common.collect.MapMaker;
import com.google.common.util.concurrent.AtomicDouble;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.zip.CRC32;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.helix.HelixManager;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.metrics.ServerTimer;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.UploadedRealtimeSegmentName;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.EmptyIndexSegment;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentColumnReader;
import org.apache.pinot.segment.local.upsert.DocIdsSnapshot.DocIdsType;
import org.apache.pinot.segment.local.utils.HashUtils;
import org.apache.pinot.segment.local.utils.SegmentPreloadUtils;
import org.apache.pinot.segment.local.utils.WatermarkUtils;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.spi.config.table.HashFunction;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.apache.pinot.spi.utils.BooleanUtils;
import org.apache.pinot.spi.utils.ConsumingSegmentConsistencyModeListener;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.roaringbitmap.PeekableIntIterator;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


@ThreadSafe
public abstract class BasePartitionUpsertMetadataManager implements PartitionUpsertMetadataManager {
  // The special value to indicate the largest comparison value is not set yet, and allow negative comparison values.
  public static final double TTL_WATERMARK_NOT_SET = Double.NEGATIVE_INFINITY;

  protected static final long OUT_OF_ORDER_EVENT_MIN_REPORT_INTERVAL_NS = TimeUnit.MINUTES.toNanos(1);
  /// Logged when a reload rebuilds a segment's upsert metadata. Takes the segment, the table and the reason.
  protected static final String FULL_RELOAD_MESSAGE = "Full reload of segment: {}, table: {}, because {}. This is "
      + "slower than a fast reload. Queries keep working, and no action is needed.";

  protected final String _tableNameWithType;
  protected final TableType _tableType;
  protected final int _partitionId;
  protected final UpsertContext _context;
  protected final List<String> _primaryKeyColumns;
  protected final List<String> _comparisonColumns;
  protected final String _deleteRecordColumn;
  protected final HashFunction _hashFunction;
  protected final PartialUpsertHandler _partialUpsertHandler;
  protected final boolean _enableSnapshot;
  protected final double _metadataTTL;
  protected final double _deletedKeysTTL;
  protected final File _tableIndexDir;
  protected final ServerMetrics _serverMetrics;
  protected final Logger _logger;

  // Tracks all the segments managed by this manager, excluding EmptySegment. A segment added or preloaded out of
  // metadata TTL is tracked too, with the valid docs of its snapshot, or with null valid docs when it has no snapshot.
  protected final Set<IndexSegment> _trackedSegments = ConcurrentHashMap.newKeySet();
  // Track all the immutable segments where changes took place since last snapshot was taken, along with their maximum
  // comparison values. The value must remain readable if a segment is destroyed while the snapshot pass is capping
  // the TTL watermark. Helix task threads and the consuming thread can update the map concurrently, so the snapshot
  // flow removes only the exact segments it persisted and retains tracked segments at the end of each round.
  // Skip mutableSegments as only immutable segments are for taking snapshots.
  private final ConcurrentHashMap<ImmutableSegmentImpl, Double> _updatedSegmentMaxComparisonValues =
      new ConcurrentHashMap<>();
  // Keep the protected Set field for extensions compiled against the previous API. Both views share one backing map.
  protected final Set<ImmutableSegmentImpl> _updatedSegmentsSinceLastSnapshot =
      _updatedSegmentMaxComparisonValues.keySet(TTL_WATERMARK_NOT_SET);
  // Keep the comparison maximum readable while an old segment is still referenced by a concurrent update or
  // snapshot pass, even after its mapped metadata is closed. Weak keys release replaced segments after those passes.
  private final ConcurrentMap<ImmutableSegmentImpl, Double> _segmentMaxComparisonValues =
      new MapMaker().weakKeys().makeMap();
  // Track all the immutable segments that have their validDocIds snapshot file persisted on disk. The snapshot flow
  // persists the snapshots of these segments before creating snapshot files for the other segments, and uses this
  // set to classify the segments without checking the segment directory or acquiring the segmentLock. The
  // queryableDocIds snapshot file is persisted along with the validDocIds snapshot file, but doesn't decide the
  // membership of this set. Only maintained when snapshot is enabled.
  protected final Set<ImmutableSegmentImpl> _segmentsWithSnapshot = ConcurrentHashMap.newKeySet();

  // NOTE: We do not persist snapshot on the first consuming segment because most segments might not be loaded yet
  // We only do this for Full-Upsert tables, for partial-upsert tables, we have a check allSegmentsLoaded
  protected volatile boolean _gotFirstConsumingSegment = false;

  protected long _lastOutOfOrderEventReportTimeNs = Long.MIN_VALUE;
  protected int _numOutOfOrderEvents = 0;

  // Used to maintain the largestSeenComparisonValue to avoid handling out-of-ttl segments/records.
  // If upsertTTL enabled, we will keep track of largestSeenComparisonValue to compute expired segments.
  protected final AtomicDouble _largestSeenComparisonValue;
  // The TTL watermark last persisted to disk. A segment out of TTL against it has an up-to-date snapshot on disk, see
  // getWatermarkToPersist().
  private volatile double _persistedWatermark;

  // The following variables are always accessed within synchronized block
  private boolean _stopped;
  // Initialize with 1 pending operation to indicate the metadata manager can take more operations
  protected int _numPendingOperations = 1;
  private boolean _closed;
  // The lock and boolean flag ensure only one thread can start preloading and preloading happens only once.
  private final Lock _preloadLock = new ReentrantLock();
  private volatile boolean _isPreloading;

  // By default, the upsert consistency mode is NONE and upsertViewManager is disabled.
  private final UpsertViewManager _upsertViewManager;

  // We track newly added segments to get them included in the list of selected segments for queries to get a more
  // complete upsert data view, e.g. the newly created consuming segment or newly uploaded immutable segments. Such
  // segments can be processed by the server even before they get included in the broker's routing table. Server can
  // remove a segment from this map if it knows the segment has been included in the broker's routing table. But
  // there is no easy or efficient way for server to know if this happens on all brokers, so we track the segments
  // for a configurable period, to wait for brokers to add the segment in routing tables.
  private final Map<String, Long> _newlyAddedSegments = new ConcurrentHashMap<>();
  private final long _newSegmentTrackingTimeMs;

  // Segment adds, preloads, replaces and removes run on Helix threads and can overlap a snapshot pass. A pass is a
  // consistent cut only if none was in progress when it started and none started before it finished.
  private final AtomicInteger _numSegmentOperationsInProgress = new AtomicInteger();
  private final AtomicLong _numSegmentOperationsStarted = new AtomicLong();
  private volatile SnapshotPass _lastSnapshotPass;

  protected BasePartitionUpsertMetadataManager(String tableNameWithType, int partitionId, UpsertContext context) {
    _tableNameWithType = tableNameWithType;
    _tableType = TableNameBuilder.getTableTypeFromTableName(tableNameWithType);
    _partitionId = partitionId;
    _context = context;
    _primaryKeyColumns = context.getPrimaryKeyColumns();
    _comparisonColumns = context.getComparisonColumns();
    _deleteRecordColumn = context.getDeleteRecordColumn();
    _hashFunction = context.getHashFunction();
    // Build a handler owned by this partition. PartialUpsertHandler is not thread safe, and merges for a partition
    // run on one consumer thread at a time, same as the _reusePreviousRow scratch state used alongside it.
    Supplier<PartialUpsertHandler> partialUpsertHandlerSupplier = context.getPartialUpsertHandlerSupplier();
    _partialUpsertHandler = partialUpsertHandlerSupplier != null ? partialUpsertHandlerSupplier.get() : null;
    _enableSnapshot = context.isSnapshotEnabled();
    _isPreloading = context.isPreloadEnabled();
    _metadataTTL = context.getMetadataTTL();
    _deletedKeysTTL = context.getDeletedKeysTTL();
    _tableIndexDir = context.getTableIndexDir();
    long trackingTimeMs = context.getNewSegmentTrackingTimeMs();
    UpsertConfig.ConsistencyMode cmode = context.getConsistencyMode();
    if (cmode == UpsertConfig.ConsistencyMode.SYNC || cmode == UpsertConfig.ConsistencyMode.SNAPSHOT) {
      _upsertViewManager = new UpsertViewManager(cmode, context);
      // For consistency mode, we have to track newly added segments, so use default tracking time to enable the
      // tracking of newly added segments if it's not enabled explicitly. This is for existing tables to work.
      // New tables are required to set a positive newSegmentTrackingTimeMs when to enable consistency mode.
      _newSegmentTrackingTimeMs =
          trackingTimeMs > 0 ? trackingTimeMs : UpsertViewManager.DEFAULT_NEW_SEGMENT_TRACKING_TIME_MS;
    } else {
      _upsertViewManager = null;
      _newSegmentTrackingTimeMs = trackingTimeMs;
    }
    _serverMetrics = ServerMetrics.get();
    _logger = LoggerFactory.getLogger(tableNameWithType + "-" + partitionId + "-" + getClass().getSimpleName());
    if (isTTLEnabled()) {
      Preconditions.checkState(_comparisonColumns.size() == 1,
          "Upsert TTL does not work with multiple comparison columns");
      Preconditions.checkState(_metadataTTL <= 0 || _enableSnapshot, "Upsert metadata TTL must have snapshot enabled");
      _largestSeenComparisonValue =
          new AtomicDouble(WatermarkUtils.loadWatermark(getWatermarkFile(), TTL_WATERMARK_NOT_SET));
    } else {
      _largestSeenComparisonValue = new AtomicDouble(TTL_WATERMARK_NOT_SET);
      WatermarkUtils.deleteWatermark(getWatermarkFile());
    }
    _persistedWatermark = _largestSeenComparisonValue.get();
  }

  @Override
  public UpsertContext getContext() {
    return _context;
  }

  @Override
  public List<String> getPrimaryKeyColumns() {
    return _primaryKeyColumns;
  }

  @Nullable
  protected MutableRoaringBitmap getQueryableDocIds(IndexSegment segment, MutableRoaringBitmap validDocIds) {
    if (_deleteRecordColumn == null) {
      return null;
    }
    MutableRoaringBitmap queryableDocIds = new MutableRoaringBitmap();
    try (PinotSegmentColumnReader deleteRecordColumnReader = new PinotSegmentColumnReader(segment,
        _deleteRecordColumn)) {
      PeekableIntIterator docIdIterator = validDocIds.getIntIterator();
      while (docIdIterator.hasNext()) {
        int docId = docIdIterator.next();
        if (!BooleanUtils.toBoolean(deleteRecordColumnReader.getValue(docId))) {
          queryableDocIds.add(docId);
        }
      }
    } catch (IOException e) {
      _logger.error("Failed to close column reader for delete record column: {} for segment: {} ", _deleteRecordColumn,
          segment.getSegmentName(), e);
    }
    return queryableDocIds;
  }

  @Override
  public boolean isPreloading() {
    return _isPreloading;
  }

  @Override
  public void preloadSegments(IndexLoadingConfig indexLoadingConfig) {
    if (!_isPreloading) {
      return;
    }
    TableDataManager tableDataManager = _context.getTableDataManager();
    Preconditions.checkNotNull(tableDataManager, "Preloading segments requires tableDataManager");
    HelixManager helixManager = tableDataManager.getHelixManager();
    ExecutorService segmentPreloadExecutor = tableDataManager.getSegmentPreloadExecutor();
    // Preloading the segments with the snapshots of validDocIds for fast upsert metadata recovery.
    // Note that there is a waiting logic between the thread pool doing the segment preloading here and the
    // other helix threads about to process segment state transitions (e.g. taking segments from OFFLINE to ONLINE).
    // The thread doing the segment preloading here must complete before the other helix threads start to handle
    // segment state transitions. This is ensured by the lock here.
    _preloadLock.lock();
    try {
      // Check the flag again to ensure preloading happens only once.
      if (!_isPreloading) {
        return;
      }
      // From now on, the _isPreloading flag is true until the segments are preloaded.
      long startTime = System.currentTimeMillis();
      doPreloadSegments(tableDataManager, indexLoadingConfig, helixManager, segmentPreloadExecutor);
      long duration = System.currentTimeMillis() - startTime;
      _serverMetrics.addTimedTableValue(_tableNameWithType, ServerTimer.UPSERT_PRELOAD_TIME_MS, duration,
          TimeUnit.MILLISECONDS);
    } catch (Exception e) {
      // We should continue even if preloading fails, so that segments not being preloaded successfully can get
      // loaded via the normal segment loading logic as done on the Helix task threads although with more costly
      // checks on the upsert metadata.
      _logger.warn("Failed to preload segments from partition: {} of table: {}, skipping", _partitionId,
          _tableNameWithType, e);
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.UPSERT_PRELOAD_FAILURE, 1);
      if (e instanceof InterruptedException) {
        // Restore the interrupted status in case the upper callers want to check.
        Thread.currentThread().interrupt();
      }
    } finally {
      _isPreloading = false;
      _preloadLock.unlock();
    }
  }

  // Keep this hook method for subclasses to extend the preloading logic as needed.
  protected void doPreloadSegments(TableDataManager tableDataManager, IndexLoadingConfig indexLoadingConfig,
      HelixManager helixManager, ExecutorService segmentPreloadExecutor)
      throws Exception {
    TableConfig tableConfig = indexLoadingConfig.getTableConfig();
    SegmentPreloadUtils.preloadSegments(tableDataManager, _partitionId, indexLoadingConfig, helixManager,
        segmentPreloadExecutor, (segmentName, segmentZKMetadata) -> {
          String tier = segmentZKMetadata.getTier();
          if (SegmentPreloadUtils.hasValidDocIdsSnapshot(tableDataManager, tableConfig, segmentName, tier)) {
            return true;
          }
          _logger.info("Skip segment: {} on tier: {} as it has no validDocIds snapshot", segmentName, tier);
          return false;
        });
  }

  @Override
  public void addSegment(ImmutableSegment segment) {
    String segmentName = segment.getSegmentName();
    if (segment instanceof EmptyIndexSegment) {
      _logger.info("Skip adding empty segment: {}", segmentName);
      return;
    }
    Preconditions.checkArgument(segment instanceof ImmutableSegmentImpl,
        "Got unsupported segment implementation: %s for segment: %s, table: %s", segment.getClass(), segmentName,
        _tableNameWithType);
    if (!startOperation()) {
      _logger.info("Skip adding segment: {} because metadata manager is already stopped", segment.getSegmentName());
      return;
    }
    ImmutableSegmentImpl immutableSegment = (ImmutableSegmentImpl) segment;
    startSegmentOperation();
    try {
      doAddSegment(immutableSegment);
      _trackedSegments.add(immutableSegment);
      trackSegmentForSnapshot(immutableSegment);
    } finally {
      finishSegmentOperation();
      finishOperation();
    }
  }

  protected boolean isTTLEnabled() {
    return _metadataTTL > 0 || _deletedKeysTTL > 0;
  }

  protected void updateLargestSeenComparisonValue(double comparisonValue) {
    if (isTTLEnabled()) {
      _largestSeenComparisonValue.getAndUpdate(v -> Math.max(v, comparisonValue));
    }
  }

  /// Only an [ImmutableSegmentImpl] has a max comparison value to read. A consuming segment has no column metadata, and
  /// the column metadata of an [EmptyIndexSegment] returns null for the max value.
  protected double getMaxComparisonValue(ImmutableSegmentImpl segment) {
    return _segmentMaxComparisonValues.computeIfAbsent(segment,
        key -> ((Number) key.getSegmentMetadata().getColumnMetadataFor(_comparisonColumns.get(0))
            .getMaxValue()).doubleValue());
  }

  protected boolean isOutOfMetadataTTL(double maxComparisonValue) {
    return _metadataTTL > 0 && _largestSeenComparisonValue.get() != TTL_WATERMARK_NOT_SET
        && maxComparisonValue < _largestSeenComparisonValue.get() - _metadataTTL;
  }

  /// Returns whether the segment can be handled as out of TTL when it's added or preloaded, i.e. with its validDocIds
  /// snapshot taken as is. Besides the watermark in memory, the segment must also be out of TTL against the persisted
  /// watermark, which is capped to keep any segment with a stale or missing snapshot within TTL. The watermark in
  /// memory alone is not enough, e.g. on server restart it's bumped by the newer segments loaded earlier.
  protected boolean canSkipSegmentOutOfTTL(double maxComparisonValue) {
    return isOutOfMetadataTTL(maxComparisonValue) && maxComparisonValue < _persistedWatermark - _metadataTTL;
  }

  protected boolean isOutOfMetadataTTL(IndexSegment segment) {
    // Only an ImmutableSegmentImpl has a max comparison value to check. A consuming segment holds the latest records of
    // the partition, and an empty segment holds no records, so both are within TTL.
    if (_metadataTTL > 0 && segment instanceof ImmutableSegmentImpl immutableSegment) {
      return isOutOfMetadataTTL(getMaxComparisonValue(immutableSegment));
    }
    return false;
  }

  /// Adds the segment out of TTL with its validDocIds snapshot, without adding its primary keys to the metadata, and
  /// returns true if skipped. A segment without snapshot has all its docs treated as valid, except on OFFLINE tables,
  /// where it's added through the regular flow instead: an OFFLINE segment without snapshot is usually just uploaded,
  /// e.g. a backfill, whose rows older than TTL would otherwise not be compared to the newer rows of the same keys
  /// still within TTL, and both would be queryable. Its keys out of TTL are removed again by the next TTL cleanup.
  protected boolean skipAddSegmentOutOfTTL(ImmutableSegmentImpl segment) {
    String segmentName = segment.getSegmentName();
    MutableRoaringBitmap validDocIdsOnDiskBitmap =
        segment.loadDocIdsFromSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    if (validDocIdsOnDiskBitmap == null && _tableType == TableType.OFFLINE) {
      _logger.info("Adding segment: {} out of TTL through the regular flow as it has no validDocIds snapshot",
          segmentName);
      return false;
    }
    _logger.info("Skip adding segment: {} because it's out of TTL", segmentName);
    if (validDocIdsOnDiskBitmap != null) {
      MutableRoaringBitmap queryableDocIds = getQueryableDocIds(segment, validDocIdsOnDiskBitmap);
      segment.enableUpsert(this, new ThreadSafeMutableRoaringBitmap(validDocIdsOnDiskBitmap),
          queryableDocIds != null ? new ThreadSafeMutableRoaringBitmap(queryableDocIds) : null);
    } else {
      _logger.warn("Failed to find validDocIds snapshot to add segment: {} out of TTL, treating all docs as valid",
          segmentName);
    }
    // Return true if segment is skipped. This boolean value allows subclass to decide whether to skip.
    return true;
  }

  protected boolean skipPreloadSegmentOutOfTTL(ImmutableSegmentImpl segment,
      MutableRoaringBitmap validDocIdsOnDiskBitmap) {
    String segmentName = segment.getSegmentName();
    _logger.info("Skip preloading segment: {} because it's out of TTL", segmentName);
    MutableRoaringBitmap queryableDocIds = getQueryableDocIds(segment, validDocIdsOnDiskBitmap);
    segment.enableUpsert(this, new ThreadSafeMutableRoaringBitmap(validDocIdsOnDiskBitmap),
        queryableDocIds != null ? new ThreadSafeMutableRoaringBitmap(queryableDocIds) : null);
    // Return true if segment is skipped. This boolean value allows subclass to decide whether to skip.
    return true;
  }

  protected void doAddSegment(ImmutableSegmentImpl segment) {
    String segmentName = segment.getSegmentName();
    _logger.info("Adding segment: {}, current primary key count: {}", segmentName, getNumPrimaryKeys());
    // Bump watermark after rows are added, otherwise a concurrent removeExpiredPrimaryKeys can expire keys we are
    // about to insert. Segments of the same partition can be added concurrently, e.g. on OFFLINE tables or during a
    // reload, so this must not assume it is the only add in flight. If addSegment throws, the
    // watermark stays unchanged - the segment's rows are not in the map, so recording their max would misrepresent
    // what we have observed and let the sweep expire other keys against a phantom watermark.
    double maxComparisonValue = isTTLEnabled() ? getMaxComparisonValue(segment) : TTL_WATERMARK_NOT_SET;
    if (isTTLEnabled() && canSkipSegmentOutOfTTL(maxComparisonValue) && skipAddSegmentOutOfTTL(segment)) {
      updateLargestSeenComparisonValue(maxComparisonValue);
      return;
    }
    long startTimeMs = System.currentTimeMillis();
    if (!_enableSnapshot) {
      deleteSnapshot(segment);
    }
    try (UpsertUtils.RecordInfoReader recordInfoReader = new UpsertUtils.RecordInfoReader(segment, _primaryKeyColumns,
        _comparisonColumns, _deleteRecordColumn)) {
      Iterator<RecordInfo> recordInfoIterator =
          UpsertUtils.getRecordInfoIterator(recordInfoReader, segment.getSegmentMetadata().getTotalDocs());
      addSegment(segment, null, null, recordInfoIterator);
    } catch (Exception e) {
      // On failure, do not bump the watermark: the segment's rows are not in the map, and bumping would let the
      // sweep expire other keys against a phantom watermark. Helix retries the transition and re-bumps.
      throw new RuntimeException(
          String.format("Caught exception while adding segment: %s, table: %s", segmentName, _tableNameWithType), e);
    }
    if (isTTLEnabled()) {
      updateLargestSeenComparisonValue(maxComparisonValue);
    }

    // Update metrics
    long numPrimaryKeys = getNumPrimaryKeys();
    updatePrimaryKeyGauge(numPrimaryKeys);
    _logger.info("Finished adding segment: {} in {}ms, current primary key count: {}", segmentName,
        System.currentTimeMillis() - startTimeMs, numPrimaryKeys);
  }

  protected abstract long getNumPrimaryKeys();

  protected void updatePrimaryKeyGauge(long numPrimaryKeys) {
    _serverMetrics.setValueOfPartitionGauge(_tableNameWithType, _partitionId, ServerGauge.UPSERT_PRIMARY_KEYS_COUNT,
        numPrimaryKeys);
  }

  protected void updatePrimaryKeyGauge() {
    updatePrimaryKeyGauge(getNumPrimaryKeys());
  }

  @Override
  public void preloadSegment(ImmutableSegment segment) {
    String segmentName = segment.getSegmentName();
    Preconditions.checkArgument(_enableSnapshot, "Snapshot must be enabled to preload segment: %s, table: %s",
        segmentName, _tableNameWithType);
    // Note that EmptyIndexSegment should not reach here either, as it doesn't have validDocIds snapshot.
    Preconditions.checkArgument(segment instanceof ImmutableSegmentImpl,
        "Got unsupported segment implementation: %s for segment: %s, table: %s", segment.getClass(), segmentName,
        _tableNameWithType);
    if (!startOperation()) {
      _logger.info("Skip preloading segment: {} because metadata manager is already stopped", segmentName);
      return;
    }
    ImmutableSegmentImpl immutableSegment = (ImmutableSegmentImpl) segment;
    startSegmentOperation();
    try {
      doPreloadSegment(immutableSegment);
      _trackedSegments.add(immutableSegment);
      trackSegmentForSnapshot(immutableSegment);
    } finally {
      finishSegmentOperation();
      finishOperation();
    }
  }

  protected void doPreloadSegment(ImmutableSegmentImpl segment) {
    String segmentName = segment.getSegmentName();
    _logger.info("Preloading segment: {}, current primary key count: {}", segmentName, getNumPrimaryKeys());
    long startTimeMs = System.currentTimeMillis();

    MutableRoaringBitmap validDocIdsOnDiskBitmap = segment.loadDocIdsFromSnapshot(
        V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    Preconditions.checkState(validDocIdsOnDiskBitmap != null,
        "Snapshot of validDocIds is required to preload segment: %s, table: %s", segmentName, _tableNameWithType);
    // Cache the maximum even when the snapshot has no valid docs: preloadSegment() still tracks this segment for
    // snapshots, and another thread may destroy it while an updated marker is being read.
    double maxComparisonValue = isTTLEnabled() ? getMaxComparisonValue(segment) : TTL_WATERMARK_NOT_SET;
    if (validDocIdsOnDiskBitmap.isEmpty()) {
      _logger.info("Skip preloading segment: {} without valid doc, current primary key count: {}",
          segment.getSegmentName(), getNumPrimaryKeys());
      ThreadSafeMutableRoaringBitmap queryableDocIds =
          (_deleteRecordColumn == null) ? null : new ThreadSafeMutableRoaringBitmap();
      segment.enableUpsert(this, new ThreadSafeMutableRoaringBitmap(), queryableDocIds);
      return;
    }
    // Bump watermark after rows are added; see doAddSegment.
    if (isTTLEnabled() && canSkipSegmentOutOfTTL(maxComparisonValue)
        && skipPreloadSegmentOutOfTTL(segment, validDocIdsOnDiskBitmap)) {
      updateLargestSeenComparisonValue(maxComparisonValue);
      return;
    }
    try (UpsertUtils.RecordInfoReader recordInfoReader = new UpsertUtils.RecordInfoReader(segment, _primaryKeyColumns,
        _comparisonColumns, _deleteRecordColumn)) {
      doPreloadSegment(segment, null, null,
          UpsertUtils.getRecordInfoIterator(recordInfoReader, validDocIdsOnDiskBitmap));
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Caught exception while preloading segment: %s, table: %s", segmentName, _tableNameWithType),
          e);
    }
    if (isTTLEnabled()) {
      updateLargestSeenComparisonValue(maxComparisonValue);
    }

    // Update metrics
    long numPrimaryKeys = getNumPrimaryKeys();
    updatePrimaryKeyGauge(numPrimaryKeys);
    _logger.info("Finished preloading segment: {} in {}ms, current primary key count: {}", segmentName,
        System.currentTimeMillis() - startTimeMs, numPrimaryKeys);
  }

  /// NOTE: no need to get segmentLock to preload segment as callers ensure the segment is processed by a single thread.
  /// NOTE: We allow passing in validDocIds and queryableDocIds here so that the value can be easily accessed from the
  ///       tests. The passed in bitmaps should always be empty.
  @VisibleForTesting
  void doPreloadSegment(ImmutableSegmentImpl segment, @Nullable ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, Iterator<RecordInfo> recordInfoIterator) {
    if (validDocIds == null) {
      validDocIds = new ThreadSafeMutableRoaringBitmap();
    }
    if (queryableDocIds == null && _deleteRecordColumn != null) {
      queryableDocIds = new ThreadSafeMutableRoaringBitmap();
    }
    addSegmentWithoutUpsert(segment, validDocIds, queryableDocIds, recordInfoIterator);
  }

  /// NOTE: We allow passing in validDocIds and queryableDocIds here so that the value can be easily accessed from the
  ///       tests. The passed in bitmaps should always be empty.
  @VisibleForTesting
  public void addSegment(ImmutableSegmentImpl segment, @Nullable ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, Iterator<RecordInfo> recordInfoIterator) {
    if (validDocIds == null) {
      validDocIds = new ThreadSafeMutableRoaringBitmap();
    }
    if (queryableDocIds == null && _deleteRecordColumn != null) {
      queryableDocIds = new ThreadSafeMutableRoaringBitmap();
    }
    doAddOrReplaceSegment(segment, validDocIds, queryableDocIds, recordInfoIterator, null, null);
  }

  protected abstract void doAddOrReplaceSegment(ImmutableSegmentImpl segment,
      ThreadSafeMutableRoaringBitmap validDocIds, @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds,
      Iterator<RecordInfo> recordInfoIterator, @Nullable IndexSegment oldSegment,
      @Nullable MutableRoaringBitmap validDocIdsForOldSegment);

  protected void addSegmentWithoutUpsert(ImmutableSegmentImpl segment, ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, Iterator<RecordInfo> recordInfoIterator) {
    doAddOrReplaceSegment(segment, validDocIds, queryableDocIds, recordInfoIterator, null, null);
  }

  /// - When the replacing segment and current segment are of [LLCSegmentName] then the PK should resolve to
  ///   row in segment with higher sequence id.
  /// - If either or both are not LLC segment, then resolve based on creation time of segment. If creation time is
  ///   same then prefer uploaded segment if other is LLCSegmentName
  /// - If both are uploaded segment, prefer standard UploadedRealtimeSegmentName, if still a tie, then resolve to
  ///   current segment.
  ///
  ///   @param segmentName replacing segment name
  ///   @param currentSegmentName current segment name having the record for the given primary key
  ///   @param segmentCreationTimeMs replacing segment creation time
  ///   @param currentSegmentCreationTimeMs current segment creation time
  ///   @return true if the record in replacing segment should replace the record in current segment
  protected boolean shouldReplaceOnComparisonTie(String segmentName, String currentSegmentName,
      long segmentCreationTimeMs, long currentSegmentCreationTimeMs) {
    // resolve using sequence id if both are LLCSegmentName
    LLCSegmentName llcSegmentName = LLCSegmentName.of(segmentName);
    LLCSegmentName currentLLCSegmentName = LLCSegmentName.of(currentSegmentName);
    if (llcSegmentName != null && currentLLCSegmentName != null) {
      return llcSegmentName.getSequenceNumber() > currentLLCSegmentName.getSequenceNumber();
    }

    // either or both are uploaded segments, prefer the latest segment
    int creationTimeComparisonRes = Long.compare(segmentCreationTimeMs, currentSegmentCreationTimeMs);
    if (creationTimeComparisonRes != 0) {
      return creationTimeComparisonRes > 0;
    }

    // if both are uploaded segment, prefer standard UploadedRealtimeSegmentName, if still a tie, then resolve to
    // current segment
    if (UploadedRealtimeSegmentName.of(currentSegmentName) != null) {
      return false;
    }
    return UploadedRealtimeSegmentName.of(segmentName) != null;
  }

  @Override
  public boolean addRecord(MutableSegment segment, RecordInfo recordInfo) {
    _gotFirstConsumingSegment = true;
    if (!startOperation()) {
      _logger.debug("Skip adding record to segment: {} because metadata manager is already stopped",
          segment.getSegmentName());
      return false;
    }
    // NOTE: Snapshot is always taken by the consuming thread before a new consuming segment starts consuming, so
    //       taking snapshot won't overlap with this method
    try {
      boolean addRecord = doAddRecord(segment, recordInfo);
      _trackedSegments.add(segment);
      return addRecord;
    } finally {
      finishOperation();
    }
  }

  /// Returns `true` when the record is added to the upsert metadata manager, `false` when the record is
  /// out-of-order thus not added.
  protected abstract boolean doAddRecord(MutableSegment segment, RecordInfo recordInfo);

  @Override
  public void replaceSegment(ImmutableSegment segment, IndexSegment oldSegment) {
    if (!startOperation()) {
      _logger.info("Skip replacing segment: {} because metadata manager is already stopped", segment.getSegmentName());
      return;
    }
    startSegmentOperation();
    try {
      doReplaceSegment(segment, oldSegment);
      if (segment instanceof ImmutableSegmentImpl immutableSegment) {
        _trackedSegments.add(immutableSegment);
        // The snapshot file is evaluated on the new segment object because the replacement might have kept it
        // (e.g. segment reload) or started from a clean segment directory (e.g. segment re-download).
        trackSegmentForSnapshot(immutableSegment);
      }
      untrackSegment(oldSegment);
    } finally {
      finishSegmentOperation();
      finishOperation();
    }
  }

  /// Runs the checks every manager shares, then [#doReplaceSegmentInPlace] for the manager's own state. The old copy
  /// must be a tracked immutable segment, since a segment whose add failed partway is never tracked and must be
  /// rebuilt by a replay. Both copies must hold the same file (same CRC and doc count), read the primary key,
  /// comparison and delete columns from stored data rather than generated defaults, and carry the same tie time. The
  /// old copy can still have null valid docs, as a segment added out of metadata TTL with no snapshot does.
  @Override
  public boolean tryReplaceSegmentInPlace(ImmutableSegment segment, IndexSegment oldSegment) {
    if (!(segment instanceof ImmutableSegmentImpl newSegment)
        || !(oldSegment instanceof ImmutableSegmentImpl oldImmutableSegment)) {
      return false;
    }
    if (!startOperation()) {
      return false;
    }
    startSegmentOperation();
    try {
      String segmentName = segment.getSegmentName();
      if (!_trackedSegments.contains(oldImmutableSegment)) {
        logFullReload(segmentName, "its current copy did not finish loading");
        return false;
      }
      String differingInput = getDifferingUpsertInput(newSegment, oldImmutableSegment);
      if (differingInput != null) {
        logFullReload(segmentName, differingInput);
        return false;
      }
      long startTimeMs = System.currentTimeMillis();
      // Mark the old copy first, as a replay does when it moves its keys. A snapshot pass that runs during the swap
      // then sees a changed segment whose lock it cannot take, and writes no first snapshot that could overlap a
      // stale file of this segment. The mark leaves with the old copy below.
      trackUpdatedSegmentsSinceLastSnapshot(oldImmutableSegment);
      if (!doReplaceSegmentInPlace(newSegment, oldImmutableSegment)) {
        return false;
      }
      // Writers keep updating the old copy's bitmap objects through locations that still name it, so the new copy must
      // hold the very same objects. A manager that breaks this fails the reload, and the old copy stays registered.
      Preconditions.checkState(newSegment.getValidDocIds() == oldImmutableSegment.getValidDocIds()
              && newSegment.getQueryableDocIds() == oldImmutableSegment.getQueryableDocIds(),
          "Manager replaced segment: %s in place without handing over the old copy's valid and queryable docs, "
              + "table: %s", segmentName, _tableNameWithType);
      _trackedSegments.add(newSegment);
      trackSegmentForSnapshot(newSegment);
      // Not untrackSegment(): a manager may release state there, such as a segment id, that the new copy now owns
      removeFromTrackingSets(oldImmutableSegment);
      _logger.info("Fast reload of segment: {}, table: {} finished in {} ms, because its data did not change. Kept {} "
              + "valid rows.", segmentName, _tableNameWithType, System.currentTimeMillis() - startTimeMs,
          newSegment.getValidDocIds() != null ? newSegment.getValidDocIds().getCardinality() : 0);
      return true;
    } finally {
      finishSegmentOperation();
      finishOperation();
    }
  }

  /// Logs why a reload rebuilds a segment's upsert metadata instead of reusing it. `reason` follows "because".
  protected void logFullReload(String segmentName, String reason) {
    _logger.info(FULL_RELOAD_MESSAGE, segmentName, _tableNameWithType, reason);
  }

  /// Returns why the two copies may hold different upsert inputs, or null when they hold the same rows for every
  /// one: the same file, upsert columns read from stored data in both, and the same tie time.
  @Nullable
  private String getDifferingUpsertInput(ImmutableSegmentImpl segment, ImmutableSegmentImpl oldSegment) {
    SegmentMetadata metadata = segment.getSegmentMetadata();
    SegmentMetadata oldMetadata = oldSegment.getSegmentMetadata();
    // The CRC covers every data and metadata file, so a same-name upload with different rows, such as an upsert
    // compaction or another minion rewrite, never matches. An unknown CRC proves nothing and sends the replace to the
    // replay.
    if (metadata.getCrc() == Long.MIN_VALUE || metadata.getCrc() != oldMetadata.getCrc()) {
      return "its data changed or its checksum is unknown";
    }
    if (metadata.getTotalDocs() != oldMetadata.getTotalDocs()) {
      return "its row count changed";
    }
    if (getAuthoritativeUpdateOrCreationTime(segment) != getAuthoritativeUpdateOrCreationTime(oldSegment)) {
      return "its creation or push time changed";
    }
    List<String> upsertColumns = new ArrayList<>(_primaryKeyColumns);
    upsertColumns.addAll(_comparisonColumns);
    if (_deleteRecordColumn != null) {
      upsertColumns.add(_deleteRecordColumn);
    }
    for (String column : upsertColumns) {
      // A generated column takes the schema default, which a reload may change without changing the CRC
      ColumnMetadata columnMetadata = metadata.getColumnMetadataFor(column);
      ColumnMetadata oldColumnMetadata = oldMetadata.getColumnMetadataFor(column);
      if (columnMetadata == null || oldColumnMetadata == null || columnMetadata.isAutoGenerated()
          || oldColumnMetadata.isAutoGenerated()) {
        return "column " + column + " has no stored values in the segment";
      }
    }
    return null;
  }

  /// Moves the manager's own upsert state from `oldSegment` to `segment`, such as record locations that refer to the
  /// old copy, and enables upsert on `segment` with the old copy's valid and queryable docs objects. Returns `false`,
  /// having changed nothing, when the state cannot be moved safely. It must not throw once it has moved any state,
  /// because the caller can undo nothing. The default supports no in place replace.
  ///
  /// A replay that failed partway can leave the old copy tracked while some keys already point at the failed copy.
  /// The shared checks cannot see that, so the manager must detect it and decline, or those keys stay on a copy that
  /// is no longer registered.
  ///
  /// The manager need not wait for writers that resolved a record to the old copy. Instead, a writer that resolves a
  /// copy through a manager-owned id must look the id up again after its bitmap update and call
  /// [#trackUpdatedSegmentsSinceLastSnapshot] on the copy the id names then, if that is not the copy it updated. Those
  /// writers are the consuming segment's ingestion, replays of other segments, the metadataTTL and deletedKeysTTL
  /// sweeps, partial upsert reads of the old copy's previous row, and a consuming segment's revert and remove. The
  /// SNAPSHOT view needs no such step, because it refreshes every copy that shares an updated copy's bitmap.
  protected boolean doReplaceSegmentInPlace(ImmutableSegmentImpl segment, ImmutableSegmentImpl oldSegment) {
    return false;
  }

  protected void doReplaceSegment(ImmutableSegment segment, IndexSegment oldSegment) {
    String segmentName = segment.getSegmentName();
    Preconditions.checkArgument(segmentName.equals(oldSegment.getSegmentName()),
        "Cannot replace segment with different name for table: %s, old segment: %s, new segment: %s",
        _tableNameWithType, oldSegment.getSegmentName(), segmentName);
    _logger.info("Replacing {} segment: {}, current primary key count: {}",
        oldSegment instanceof ImmutableSegment ? "immutable" : "mutable", segmentName, getNumPrimaryKeys());
    long startTimeMs = System.currentTimeMillis();

    if (segment instanceof EmptyIndexSegment) {
      _logger.info("Skip adding empty segment: {}", segmentName);
      replaceSegment(segment, null, null, null, oldSegment);
      return;
    }
    Preconditions.checkArgument(segment instanceof ImmutableSegmentImpl,
        "Got unsupported segment implementation: %s for segment: %s, table: %s", segment.getClass(), segmentName,
        _tableNameWithType);
    ImmutableSegmentImpl immutableSegment = (ImmutableSegmentImpl) segment;
    // Bump watermark after replaceSegment; see doAddSegment. A segment may be uploaded directly to the table to
    // replace an old one; the incoming validDocIds bitmap is not populated yet, so we cannot skip even if the
    // segment is out of TTL.
    double maxComparisonValue = isTTLEnabled() ? getMaxComparisonValue(immutableSegment) : TTL_WATERMARK_NOT_SET;
    try (UpsertUtils.RecordInfoReader recordInfoReader = new UpsertUtils.RecordInfoReader(segment, _primaryKeyColumns,
        _comparisonColumns, _deleteRecordColumn)) {
      // Reload-only fast path for an upsert + TTL table. The incoming segment carries a validDocIds snapshot ONLY when
      // the reload flow placed it there (see BaseTableDataManager.reloadSegment); segment commits and uploads always
      // build a fresh segment without one and fall through to the full scan below, unaffected. Rebuilding from just the
      // snapshot's valid docs avoids resurrecting primary keys already expired/deleted by TTL.
      MutableRoaringBitmap validDocIdsOnDiskBitmap = null;
      if (isTTLEnabled()) {
        validDocIdsOnDiskBitmap = immutableSegment.loadDocIdsFromSnapshot(
            V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
      }
      Iterator<RecordInfo> recordInfoIterator;
      if (validDocIdsOnDiskBitmap != null) {
        // Rebuild from the snapshot's docIds as-is. On a forceDownload reload with a CRC mismatch the snapshot may have
        // been taken on a different copy of the segment, so its docIds are not guaranteed to map to the same rows here;
        // the operator accepted that risk by requesting forceDownload.
        _logger.info("Replacing segment: {} on reload using validDocIds snapshot with {} valid docs (snapshot docIds "
            + "are used as-is and assumed to map to this segment)", segmentName,
            validDocIdsOnDiskBitmap.getCardinality());
        recordInfoIterator = UpsertUtils.getRecordInfoIterator(recordInfoReader, validDocIdsOnDiskBitmap);
      } else {
        // No validDocIds snapshot on the incoming segment: rebuild by scanning all docs in the segment.
        _logger.info("Replacing segment: {} using all {} docs (no validDocIds snapshot available)", segmentName,
            segment.getSegmentMetadata().getTotalDocs());
        recordInfoIterator =
            UpsertUtils.getRecordInfoIterator(recordInfoReader, segment.getSegmentMetadata().getTotalDocs());
      }
      replaceSegment(segment, null, null, recordInfoIterator, oldSegment);
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Caught exception while replacing segment: %s, table: %s, message: %s", segmentName,
              _tableNameWithType, e.getMessage()), e);
    }
    if (isTTLEnabled()) {
      updateLargestSeenComparisonValue(maxComparisonValue);
    }

    // Update metrics
    long numPrimaryKeys = getNumPrimaryKeys();
    updatePrimaryKeyGauge(numPrimaryKeys);
    _logger.info("Finished replacing segment: {} in {}ms, current primary key count: {}", segmentName,
        System.currentTimeMillis() - startTimeMs, numPrimaryKeys);
  }

  /// NOTE: We allow passing in validDocIds and queryableDocIds here so that the value can be easily accessed from
  /// tests.
  ///       The passed-in bitmaps should always be empty.
  @VisibleForTesting
  public void replaceSegment(ImmutableSegment segment, @Nullable ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, @Nullable Iterator<RecordInfo> recordInfoIterator,
      IndexSegment oldSegment) {
    // Currently when TTL is enabled, we don't support skip loading out-of-TTL segment with snapshots, since we don't
    // know which docs are valid in the new segment.
    // TODO: when ttl is enabled, we can allow
    //       (1) skip loading segments without any invalid docs.
    //       (2) assign the invalid docs from the replaced segment to the new segment.
    String segmentName = segment.getSegmentName();
    MutableRoaringBitmap validDocIdsForOldSegment = null;
    if (_upsertViewManager == null) {
      // When not using consistency mode, we use a copy of the validDocIds bitmap of the old segment to keep the old
      // segment intact during segment replacement and queries access the old segment during segment replacement.
      validDocIdsForOldSegment = getValidDocIdsForOldSegment(oldSegment);
    }
    if (recordInfoIterator != null) {
      Preconditions.checkArgument(segment instanceof ImmutableSegmentImpl,
          "Got unsupported segment implementation: %s for segment: %s, table: %s", segment.getClass(), segmentName,
          _tableNameWithType);
      if (validDocIds == null) {
        validDocIds = new ThreadSafeMutableRoaringBitmap();
      }
      if (queryableDocIds == null && _deleteRecordColumn != null) {
        queryableDocIds = new ThreadSafeMutableRoaringBitmap();
      }
      doAddOrReplaceSegment((ImmutableSegmentImpl) segment, validDocIds, queryableDocIds, recordInfoIterator,
          oldSegment, validDocIdsForOldSegment);
    }
    if (_upsertViewManager != null) {
      // When using consistency mode, the old segment's bitmap is updated in place, so we get the validDocIds after
      // segment replacement is done.
      validDocIdsForOldSegment = getValidDocIdsForOldSegment(oldSegment);
    }
    if (validDocIdsForOldSegment != null && !validDocIdsForOldSegment.isEmpty()) {
      if (shouldRevertMetadataOnInconsistency(oldSegment)) {
        // If there are still valid docs in the old segment, validate and revert the metadata of the
        // consuming segment in place
        revertSegmentUpsertMetadata(oldSegment, segmentName, validDocIdsForOldSegment);
        return;
      }
      _logger.warn("Found {} primary keys not replaced for segment: {}",
          validDocIdsForOldSegment.getCardinality(), segmentName);
      updateInconsistentRowsMetric(validDocIdsForOldSegment.getCardinality());
      removeSegment(oldSegment, validDocIdsForOldSegment);
    }
  }

  /// Determines whether metadata should be reverted when inconsistencies are detected during segment replacement.
  /// This is only applicable when in PROTECTED mode, the old segment is a mutable segment,
  /// and the table has inconsistent state configurations.
  ///
  /// @param oldSegment the old segment being replaced
  /// @return true if metadata revert should be performed on inconsistency
  @Override
  public boolean shouldRevertMetadataOnInconsistency(IndexSegment oldSegment) {
    return ConsumingSegmentConsistencyModeListener.getInstance().getConsistencyMode()
        == ConsumingSegmentConsistencyModeListener.Mode.PROTECTED
        && oldSegment instanceof MutableSegment
        && _context.isTableTypeInconsistentDuringConsumption();
  }

  /// Reverts segment upsert metadata
  protected void revertSegmentUpsertMetadata(IndexSegment oldSegment, String segmentName,
      MutableRoaringBitmap validDocIdsForOldSegment) {
    _logger.info("Inconsistencies noticed for the segment: {} across servers, reverting the metadata to resolve...",
        segmentName);
    // Revert the keys in the segment to previous location and remove the newly added keys
    try {
      removeSegment(oldSegment, validDocIdsForOldSegment);
    } catch (RuntimeException e) {
      String message = "UPSERT_METADATA_REVERT_FAILED: table=" + _tableNameWithType + ", partition=" + _partitionId
          + ", segment=" + segmentName + ". Protected metadata revert did not complete; "
          + "manual reconstruction and replay are required.";
      _logger.error(message, e);
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.UPSERT_METADATA_REVERT_FAILURES, 1);
      // Moving the segment to ERROR does not repair partially reverted metadata. Report the failure for alerting
      // instead, so operators can reconstruct and replay the affected partition from the failed segment's sequence.
      return;
    }
    if (!hasPrevKeyToRecordLocations()) {
      _logger.info("Successfully resolved inconsistency for segment: {} across servers", segmentName);
      return;
    }
    int numKeysStillNotReplaced = getPrevKeyToRecordLocationSize();
    if (numKeysStillNotReplaced > 0) {
      _logger.warn("Found {} primary keys not replaced for segment: {} after revert attempt",
          numKeysStillNotReplaced, segmentName);
      updateInconsistentRowsMetric(numKeysStillNotReplaced);
      // Clear the map when inconsistencies still exist for the consuming segments
      clearPrevKeyToRecordLocation();
    }
  }

  protected void updateInconsistentRowsMetric(int numKeysStillNotReplaced) {
    if (_partialUpsertHandler != null) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.PARTIAL_UPSERT_KEYS_NOT_REPLACED,
          numKeysStillNotReplaced);
    } else if (_context.isDropOutOfOrderRecord() || _context.getOutOfOrderRecordColumn() != null) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.REALTIME_UPSERT_INCONSISTENT_ROWS,
          numKeysStillNotReplaced);
    } else {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.FULL_UPSERT_KEYS_NOT_REPLACED,
          numKeysStillNotReplaced);
    }
  }

  private MutableRoaringBitmap getValidDocIdsForOldSegment(IndexSegment oldSegment) {
    return oldSegment.getValidDocIds() != null ? oldSegment.getValidDocIds().getMutableRoaringBitmap() : null;
  }

  protected abstract void removeSegment(IndexSegment segment, MutableRoaringBitmap validDocIds);

  protected void removeSegment(IndexSegment segment, Iterator<PrimaryKey> primaryKeyIterator) {
    throw new UnsupportedOperationException("Both removeSegment(segment, validDocID) and "
        + "removeSegment(segment, pkIterator) are not implemented. Implement one of them to support removal.");
  }

  @Override
  public void removeSegment(IndexSegment segment) {
    String segmentName = segment.getSegmentName();
    if (!_trackedSegments.contains(segment)) {
      _logger.info("Skip removing untracked (replaced or empty) segment: {}", segmentName);
      return;
    }
    if (!startOperation()) {
      _logger.info("Skip removing segment: {} because metadata manager is already stopped", segmentName);
      return;
    }
    startSegmentOperation();
    try {
      // Skip removing the upsert metadata of segment that is out of metadata TTL. The expired metadata is removed
      // while creating new consuming segment in batches.
      if (isOutOfMetadataTTL(segment)) {
        _logger.info("Skip removing segment: {} because it's out of TTL", segmentName);
      } else {
        doRemoveSegment(segment);
      }
      untrackSegment(segment);
    } finally {
      finishSegmentOperation();
      finishOperation();
    }
  }

  protected void doRemoveSegment(IndexSegment segment) {
    String segmentName = segment.getSegmentName();
    _logger.info("Removing {} segment: {}, current primary key count: {}",
        segment instanceof ImmutableSegment ? "immutable" : "mutable", segmentName, getNumPrimaryKeys());
    long startTimeMs = System.currentTimeMillis();

    MutableRoaringBitmap validDocIds =
        segment.getValidDocIds() != null ? segment.getValidDocIds().getMutableRoaringBitmap() : null;
    if (validDocIds == null || validDocIds.isEmpty()) {
      _logger.info("Skip removing segment without valid docs: {}", segmentName);
      return;
    }

    _logger.info("Removing {} primary keys for segment: {}", validDocIds.getCardinality(), segmentName);
    if (shouldRevertMetadataOnInconsistency(segment)) {
      revertSegmentUpsertMetadata(segment, segmentName, validDocIds);
    } else {
      removeSegment(segment, validDocIds);
    }

    // Update metrics
    long numPrimaryKeys = getNumPrimaryKeys();
    updatePrimaryKeyGauge(numPrimaryKeys);
    _logger.info("Finished removing segment: {} in {}ms, current primary key count: {}", segmentName,
        System.currentTimeMillis() - startTimeMs, numPrimaryKeys);
  }

  @Override
  public GenericRow updateRecord(GenericRow record, RecordInfo recordInfo) {
    // Directly return the record when partial-upsert is not enabled
    if (_partialUpsertHandler == null) {
      return record;
    }
    if (!startOperation()) {
      _logger.debug("Skip updating record because metadata manager is already stopped");
      return record;
    }
    try {
      return doUpdateRecord(record, recordInfo);
    } finally {
      finishOperation();
    }
  }

  protected abstract GenericRow doUpdateRecord(GenericRow record, RecordInfo recordInfo);

  protected void handleOutOfOrderEvent(Object currentComparisonValue, Object recordComparisonValue) {
    boolean isPartialUpsertTable = (_partialUpsertHandler != null);
    _serverMetrics.addMeteredTableValue(_tableNameWithType,
        isPartialUpsertTable ? ServerMeter.PARTIAL_UPSERT_OUT_OF_ORDER : ServerMeter.UPSERT_OUT_OF_ORDER, 1L);
    _numOutOfOrderEvents++;
    long currentTimeNs = System.nanoTime();
    if (currentTimeNs - _lastOutOfOrderEventReportTimeNs > OUT_OF_ORDER_EVENT_MIN_REPORT_INTERVAL_NS) {
      _logger.warn("Skipped {} out-of-order events for {} upsert table {} (the last event has current comparison "
              + "value: {}, record comparison value: {})", _numOutOfOrderEvents,
          (isPartialUpsertTable ? "partial" : "full"), _tableNameWithType, currentComparisonValue,
          recordComparisonValue);
      _lastOutOfOrderEventReportTimeNs = currentTimeNs;
      _numOutOfOrderEvents = 0;
    }
  }

  /// When we have to process a new segment, if there are comparison value ties for the same primary-key within the
  /// segment, then for Partial Upsert tables we need to make sure that the record location map is updated only
  /// for the latest version of the record. This is specifically a concern for Partial Upsert tables because Realtime
  /// consumption can potentially end up reading the wrong version of a record, which will lead to permanent
  /// data-inconsistency.
  ///
  ///  This function returns an iterator that will de-dup records with the same primary-key. Moreover, for comparison
  ///  ties, it will only keep the latest record. This iterator can then further be used to update the primary-key
  ///  record location map safely.
  ///
  /// @param recordInfoIterator iterator over the new segment
  /// @param hashFunction       hash function configured for Upsert's primary keys
  /// @return iterator that returns de-duplicated records. To resolve ties for comparison column values, we prefer to
  ///         return the latest record.
  protected static Iterator<RecordInfo> resolveComparisonTies(Iterator<RecordInfo> recordInfoIterator,
      HashFunction hashFunction) {
    return getDeduplicatedRecordInfos(recordInfoIterator, hashFunction).iterator();
  }

  /// Returns the records that [#resolveComparisonTies] iterates over. The collection is not modified afterward, so
  /// iterating it again returns the records in the same order.
  @SuppressWarnings({"rawtypes", "unchecked"})
  protected static Collection<RecordInfo> getDeduplicatedRecordInfos(Iterator<RecordInfo> recordInfoIterator,
      HashFunction hashFunction) {
    Map<Object, RecordInfo> deDuplicatedRecordInfo = new HashMap<>();
    while (recordInfoIterator.hasNext()) {
      RecordInfo recordInfo = recordInfoIterator.next();
      Comparable newComparisonValue = recordInfo.getComparisonValue();
      deDuplicatedRecordInfo.compute(HashUtils.hashPrimaryKey(recordInfo.getPrimaryKey(), hashFunction),
          (key, maxComparisonValueRecordInfo) -> {
            if (maxComparisonValueRecordInfo == null) {
              return recordInfo;
            }
            int comparisonResult = newComparisonValue.compareTo(maxComparisonValueRecordInfo.getComparisonValue());
            if (comparisonResult >= 0) {
              return recordInfo;
            }
            return maxComparisonValueRecordInfo;
          });
    }
    return deDuplicatedRecordInfo.values();
  }

  @Override
  public void takeSnapshot() {
    takeSnapshot(null);
  }

  @Override
  public void takeSnapshot(String consumingSegmentName, String consumedUpToOffset) {
    takeSnapshot(new DocIdsSnapshot.Trigger(consumingSegmentName, consumedUpToOffset));
  }

  private void takeSnapshot(@Nullable DocIdsSnapshot.Trigger trigger) {
    if (!_enableSnapshot) {
      return;
    }
    // REALTIME full upsert: wait for the first consuming segment. It starts after all segments are loaded.
    // OFFLINE: OfflineTableDataManager calls this only after all segments are loaded.
    if (_tableType == TableType.REALTIME && _partialUpsertHandler == null && !_gotFirstConsumingSegment) {
      // We only skip for full-Upsert tables, for partial-upsert tables, we have a check allSegmentsLoaded in
      // RealtimeTableDataManager.
      _logger.info("Skip taking snapshot before getting the first consuming segment for full-upsert table");
      return;
    }
    if (!startOperation()) {
      _logger.info("Skip taking snapshot because metadata manager is already stopped");
      return;
    }
    // Read the started count before the in-progress count, the reverse of the order startSegmentOperation() bumps them
    // in, so an operation that overlaps the pass always shows up in one of the two
    long numSegmentOperationsStarted = _numSegmentOperationsStarted.get();
    boolean noSegmentOperationInProgress = _numSegmentOperationsInProgress.get() == 0;
    boolean consistent = false;
    try {
      long startTime = System.currentTimeMillis();
      doTakeSnapshot(trigger);
      consistent = noSegmentOperationInProgress && _numSegmentOperationsStarted.get() == numSegmentOperationsStarted;
      long duration = System.currentTimeMillis() - startTime;
      _serverMetrics.addTimedTableValue(_tableNameWithType, ServerTimer.UPSERT_SNAPSHOT_TIME_MS, duration,
          TimeUnit.MILLISECONDS);
    } catch (Exception e) {
      _logger.warn("Caught exception while taking snapshot", e);
    } finally {
      recordSnapshotPass(consistent);
      finishOperation();
    }
  }

  @Nullable
  @Override
  public SnapshotPass getLastSnapshotPass() {
    return _lastSnapshotPass;
  }

  private void startSegmentOperation() {
    _numSegmentOperationsInProgress.incrementAndGet();
    _numSegmentOperationsStarted.incrementAndGet();
  }

  private void finishSegmentOperation() {
    _numSegmentOperationsInProgress.decrementAndGet();
  }

  private void recordSnapshotPass(boolean consistent) {
    // Name alone is not enough, because minion tasks such as upsert compaction upload a new copy of a segment under the
    // same name. It uses the data CRC rather than the full CRC, so a local build kept on a data CRC match, e.g. with a
    // Lucene text index, still matches the committed copy.
    TreeMap<String, Long> segmentVersions = new TreeMap<>();
    for (IndexSegment segment : _trackedSegments) {
      if (segment instanceof ImmutableSegmentImpl) {
        if (!_trackedSegments.contains(segment)) {
          consistent = false;
          continue;
        }
        SegmentMetadata segmentMetadata = segment.getSegmentMetadata();
        long dataCrc = segmentMetadata.getDataCrc();
        segmentVersions.put(segment.getSegmentName(), dataCrc >= 0 ? dataCrc : segmentMetadata.getCrc());
      } else {
        // The pass runs before the new consuming segment takes its first record, so a tracked mutable segment is an
        // earlier one still waiting to be sealed. Its rows may not match the committed copy yet.
        consistent = false;
      }
    }
    CRC32 crc = new CRC32();
    for (Map.Entry<String, Long> entry : segmentVersions.entrySet()) {
      crc.update((entry.getKey() + ':' + entry.getValue() + '\n').getBytes(StandardCharsets.UTF_8));
    }
    // A changed segment the pass skipped, e.g. on segmentLock contention, keeps a stale snapshot file
    _lastSnapshotPass = new SnapshotPass(crc.getValue(), segmentVersions.size(),
        consistent && _updatedSegmentsSinceLastSnapshot.isEmpty(), System.currentTimeMillis());
  }

  protected void doTakeSnapshot() {
    doTakeSnapshot(null);
  }

  /// The trigger is the consumer startup that asked for this snapshot, stored with each bitmap written in this round.
  protected void doTakeSnapshot(@Nullable DocIdsSnapshot.Trigger trigger) {
    int numTrackedSegments = _trackedSegments.size();
    long numPrimaryKeysInSnapshot = 0L;
    long numQueryableDocIdsInSnapshot = 0L;
    _logger.info("Taking snapshot for {} segments", numTrackedSegments);
    long startTimeMs = System.currentTimeMillis();

    int numImmutableSegments = 0;
    int numConsumingSegments = 0;
    int numUnchangedSegments = 0;
    // The segments without snapshots on disk should take their snapshots after the segments with existing snapshots
    // persist theirs, so that when there is failure to persist the existing snapshots, no new snapshot file is added
    // on disk, and the validDocIds snapshots kept on disk still track an exclusive set of valid docs across
    // segments. This works because the valid docs as tracked by the existing snapshots can only get less, and the
    // preloading requires no overlap of valid docs among the snapshots on disk to work correctly. The
    // queryableDocIds snapshots are not used during preload currently - storing them so we could better extend the
    // functionality.
    List<ImmutableSegmentImpl> segmentsWithSnapshot = new ArrayList<>();
    List<ImmutableSegmentImpl> segmentsWithoutSnapshot = new ArrayList<>();
    for (IndexSegment segment : _trackedSegments) {
      if (segment instanceof ImmutableSegmentImpl immutableSegment) {
        if (!_updatedSegmentsSinceLastSnapshot.contains(segment)) {
          // if no updates since last snapshot then skip
          numUnchangedSegments++;
          continue;
        }
        if (_segmentsWithSnapshot.contains(segment)) {
          segmentsWithSnapshot.add(immutableSegment);
        } else {
          segmentsWithoutSnapshot.add(immutableSegment);
        }
      } else {
        numConsumingSegments++;
      }
    }
    TableDataManager tableDataManager = _context.getTableDataManager();
    Preconditions.checkNotNull(tableDataManager, "Taking snapshot requires tableDataManager");
    boolean isSegmentSkipped = false;
    for (ImmutableSegmentImpl segment : segmentsWithSnapshot) {
      // Acquire the segmentLock when taking snapshot for the segment because the segment directory can be modified,
      // e.g. a new snapshot file can be added to the directory. If not taking the lock, the Helix task thread
      // replacing the segment could fail. For example, we found FileUtils.cleanDirectory() failed due to
      // DirectoryNotEmptyException because a new snapshot file got added into the segment directory just between two
      // major cleanup steps in the cleanDirectory() method.
      // The lock is acquired in a non-blocking manner so that the consuming thread is not blocked by the thread
      // processing the segment, which can hold the segmentLock for long, e.g. reloading the segment.
      String segmentName = segment.getSegmentName();
      Lock segmentLock = tableDataManager.getSegmentLock(segmentName);
      Double mark = null;
      boolean persisted = false;
      boolean locked = segmentLock.tryLock();
      if (!locked) {
        // The snapshot kept on disk might have become stale, so skip creating new snapshot files in the next loop to
        // keep all the snapshots on disk disjoint with each other.
        _logger.warn("Could not get segmentLock to take snapshot for segment: {}, skipping", segmentName);
        isSegmentSkipped = true;
        continue;
      }
      try {
        // The segment can be replaced or removed by another thread before the segmentLock is acquired. The replaced
        // segment object no longer owns the segment directory, and its bitmaps might have been drained by the
        // replacement, so skip persisting them. The new segment object is tracked as updated, and will be covered by
        // the next snapshot round. The snapshot kept on disk for the segment might be stale though, so also skip
        // creating new snapshot files in the next loop.
        if (!_trackedSegments.contains(segment)) {
          _logger.warn("Segment: {} got replaced or removed before taking snapshot, skipping", segmentName);
          isSegmentSkipped = true;
          continue;
        }
        // Drop the mark before reading the bitmaps, so an update made after the read marks the segment again
        mark = _updatedSegmentMaxComparisonValues.remove(segment);
        ThreadSafeMutableRoaringBitmap validDocIds = segment.getValidDocIds();
        // NOTE: Segment out of TTL without snapshot might have null validDocIds
        if (validDocIds != null) {
          ThreadSafeMutableRoaringBitmap.CardinalityAndBytes validDocIdsOnDiskBitmap =
              validDocIds.getBytesAndCardinality();
          segment.persistDocIdsSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME, validDocIdsOnDiskBitmap,
              DocIdsSnapshot.metadata(validDocIdsOnDiskBitmap, DocIdsType.VALID_DOC_IDS, trigger));
          numPrimaryKeysInSnapshot += validDocIdsOnDiskBitmap.getCardinality();
        }
        if (_deleteRecordColumn != null) {
          ThreadSafeMutableRoaringBitmap queryableDocIds = segment.getQueryableDocIds();
          if (queryableDocIds != null) {
            ThreadSafeMutableRoaringBitmap.CardinalityAndBytes queryableDocIdsOnDiskBitmap =
                queryableDocIds.getBytesAndCardinality();
            segment.persistDocIdsSnapshot(
                V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME, queryableDocIdsOnDiskBitmap,
                DocIdsSnapshot.metadata(queryableDocIdsOnDiskBitmap, DocIdsType.QUERYABLE_DOC_IDS, trigger));
            numQueryableDocIdsInSnapshot += queryableDocIdsOnDiskBitmap.getCardinality();
          }
        }
        numImmutableSegments++;
        persisted = true;
      } catch (Exception e) {
        _logger.warn("Caught exception while taking snapshot for segment: {}, skipping", segmentName, e);
        isSegmentSkipped = true;
      } finally {
        // Also on an Error, such as an OutOfMemoryError, which the consumer thread survives
        if (!persisted) {
          restoreSnapshotMark(segment, mark);
        }
        segmentLock.unlock();
      }
    }
    // If we have skipped any segments in the previous for-loop, we should skip the next for-loop, basically to not
    // add new snapshot files on disk. This ensures all the validDocIds snapshots kept on disk are still disjoint
    // with each other, although some of them may have become stale, i.e. tracking more valid docs than expected.
    if (!isSegmentSkipped) {
      for (ImmutableSegmentImpl segment : segmentsWithoutSnapshot) {
        String segmentName = segment.getSegmentName();
        Lock segmentLock = tableDataManager.getSegmentLock(segmentName);
        // Unlike the previous loop, skipping a segment here on lock contention is benign: no snapshot file is
        // written for it, so the snapshots kept on disk remain disjoint, and the segment stays tracked as updated
        // to be retried in the next snapshot round. This is expected for the just committed segment, whose
        // segmentLock can still be held by the thread replacing it with the immutable one.
        Double mark = null;
        boolean persisted = false;
        boolean locked = segmentLock.tryLock();
        if (!locked) {
          _logger.warn("Could not get segmentLock to take snapshot for segment: {} w/o snapshot, skipping",
              segmentName);
          continue;
        }
        try {
          // The segment can be replaced or removed by another thread after it was classified without snapshot.
          // The replaced segment object no longer owns the segment directory, so skip persisting its bitmaps.
          if (!_trackedSegments.contains(segment)) {
            _logger.warn("Segment: {} got replaced or removed before taking snapshot, skipping", segmentName);
            continue;
          }
          // Drop the mark before reading the bitmaps, so an update made after the read marks the segment again
          mark = _updatedSegmentMaxComparisonValues.remove(segment);
          ThreadSafeMutableRoaringBitmap validDocIds = segment.getValidDocIds();
          // NOTE: Segment out of TTL without snapshot might have null validDocIds
          if (validDocIds != null) {
            ThreadSafeMutableRoaringBitmap.CardinalityAndBytes validDocIdsOnDiskBitmap =
                validDocIds.getBytesAndCardinality();
            segment.persistDocIdsSnapshot(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME, validDocIdsOnDiskBitmap,
                DocIdsSnapshot.metadata(validDocIdsOnDiskBitmap, DocIdsType.VALID_DOC_IDS, trigger));
            // The segment has its validDocIds snapshot file on disk now, so handle it as a segment with snapshot
            // from now on, even if persisting the queryableDocIds snapshot below fails.
            _segmentsWithSnapshot.add(segment);
            numPrimaryKeysInSnapshot += validDocIdsOnDiskBitmap.getCardinality();
          }
          if (_deleteRecordColumn != null) {
            ThreadSafeMutableRoaringBitmap queryableDocIds = segment.getQueryableDocIds();
            if (queryableDocIds != null) {
              ThreadSafeMutableRoaringBitmap.CardinalityAndBytes queryableDocIdsOnDiskBitmap =
                  queryableDocIds.getBytesAndCardinality();
              segment.persistDocIdsSnapshot(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME,
                  queryableDocIdsOnDiskBitmap,
                  DocIdsSnapshot.metadata(queryableDocIdsOnDiskBitmap, DocIdsType.QUERYABLE_DOC_IDS, trigger));
              numQueryableDocIdsInSnapshot += queryableDocIdsOnDiskBitmap.getCardinality();
            }
          }
          numImmutableSegments++;
          persisted = true;
        } catch (Exception e) {
          _logger.warn("Caught exception while taking snapshot for segment: {} w/o snapshot, skipping", segmentName, e);
        } finally {
          if (!persisted) {
            restoreSnapshotMark(segment, mark);
          }
          segmentLock.unlock();
        }
      }
    }
    _updatedSegmentsSinceLastSnapshot.retainAll(_trackedSegments);
    _segmentsWithSnapshot.retainAll(_trackedSegments);
    // Persist TTL watermark after taking snapshots if TTL is enabled, so that segments out of TTL can be loaded with
    // updated validDocIds bitmaps. If the TTL watermark is persisted first, segments out of TTL may get loaded with
    // stale bitmaps or even no bitmap snapshots to use.
    if (isTTLEnabled()) {
      double watermark = getWatermarkToPersist();
      WatermarkUtils.persistWatermark(watermark, getWatermarkFile());
      _persistedWatermark = watermark;
    }
    updateSnapshotMetrics(numImmutableSegments, numPrimaryKeysInSnapshot, numQueryableDocIdsInSnapshot,
        numTrackedSegments, numConsumingSegments, numUnchangedSegments);
    _logger.info("Finished taking snapshot for {} immutable segments with {} ({} queryable) primary keys "
            + "(out of {} total segments, {} are consuming segments) in {} ms", numImmutableSegments,
        numPrimaryKeysInSnapshot, numQueryableDocIdsInSnapshot, numTrackedSegments,
        numConsumingSegments, System.currentTimeMillis() - startTimeMs);
  }

  /// Returns the TTL watermark to persist after taking snapshots. A segment still tracked as updated after the snapshot
  /// pass, e.g. skipped on segmentLock contention or added while the pass ran, has a stale snapshot or no snapshot on
  /// disk. If such segment were out of TTL after a restart, it would be added with the stale snapshot, or with all
  /// docs treated as valid when there is no snapshot, which shows up as duplicate rows on this replica only. So cap
  /// the persisted watermark to keep such segments within TTL, and get them added with the regular flow after restart.
  /// The watermark in memory is not changed, and primary keys are still expired against it, so a segment that keeps
  /// missing its snapshot doesn't keep the expired primary keys in memory.
  @VisibleForTesting
  double getWatermarkToPersist() {
    double watermark = _largestSeenComparisonValue.get();
    if (_metadataTTL <= 0) {
      return watermark;
    }
    double cappedWatermark = watermark;
    // An updated segment observed while being untracked can later return with a stale snapshot. Use the maximum
    // captured when it was marked updated, because its mapped metadata may have closed during this pass.
    for (Map.Entry<ImmutableSegmentImpl, Double> entry : _updatedSegmentMaxComparisonValues.entrySet()) {
      double maxComparisonValue = entry.getValue();
      if (maxComparisonValue == TTL_WATERMARK_NOT_SET) {
        // The marker may be visible before markUpdatedForSnapshot() reads the maximum. Read it under the segment lock
        // while the segment is still available; otherwise do not trust a stale snapshot.
        ImmutableSegmentImpl segment = entry.getKey();
        if (!segment.tryAcquireReadLock()) {
          cappedWatermark = TTL_WATERMARK_NOT_SET;
          break;
        }
        try {
          maxComparisonValue = getMaxComparisonValue(segment);
        } finally {
          segment.releaseReadLock();
        }
      }
      double maxWatermark = maxComparisonValue + _metadataTTL;
      // Make sure the segment is not out of TTL as checked by isOutOfMetadataTTL(), regardless of rounding
      while (maxComparisonValue < maxWatermark - _metadataTTL) {
        maxWatermark = Math.nextDown(maxWatermark);
      }
      cappedWatermark = Math.min(cappedWatermark, maxWatermark);
    }
    if (cappedWatermark < watermark) {
      _logger.warn("Capped TTL watermark to persist from: {} to: {} because some segments missed taking snapshot",
          watermark, cappedWatermark);
    }
    return cappedWatermark;
  }

  private void updateSnapshotMetrics(int numImmutableSegments, long numPrimaryKeysInSnapshot,
      long numQueryableDocIdsInSnapshot, int numTrackedSegments, int numConsumingSegments, int numUnchangedSegments) {
    _serverMetrics.setValueOfPartitionGauge(_tableNameWithType, _partitionId,
        ServerGauge.UPSERT_VALID_DOC_ID_SNAPSHOT_COUNT, numImmutableSegments);
    if (_deleteRecordColumn != null) {
      _serverMetrics.setValueOfPartitionGauge(_tableNameWithType, _partitionId,
          ServerGauge.UPSERT_QUERYABLE_DOC_ID_SNAPSHOT_COUNT, numImmutableSegments);
    }
    _serverMetrics.setValueOfPartitionGauge(_tableNameWithType, _partitionId,
        ServerGauge.UPSERT_PRIMARY_KEYS_IN_SNAPSHOT_COUNT, numPrimaryKeysInSnapshot);
    if (_deleteRecordColumn != null) {
      _serverMetrics.setValueOfPartitionGauge(_tableNameWithType, _partitionId,
          ServerGauge.UPSERT_QUERYABLE_DOCS_IN_SNAPSHOT_COUNT, numQueryableDocIdsInSnapshot);
    }
    int numMissedSegments = numTrackedSegments - numImmutableSegments - numConsumingSegments - numUnchangedSegments;
    if (numMissedSegments > 0) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, String.valueOf(_partitionId),
          ServerMeter.UPSERT_MISSED_VALID_DOC_ID_SNAPSHOT_COUNT, numMissedSegments);
      _logger.warn("Missed taking snapshot for {} immutable segments", numMissedSegments);
      if (_deleteRecordColumn != null) {
        _serverMetrics.addMeteredTableValue(_tableNameWithType, String.valueOf(_partitionId),
            ServerMeter.UPSERT_MISSED_QUERYABLE_DOC_ID_SNAPSHOT_COUNT, numMissedSegments);
      }
    }
  }

  protected void deleteSnapshot(ImmutableSegmentImpl segment) {
    segment.deleteSnapshotFile(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    if (_deleteRecordColumn != null) {
      segment.deleteSnapshotFile(V1Constants.QUERYABLE_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
    }
  }

  protected File getWatermarkFile() {
    return new File(_tableIndexDir, V1Constants.TTL_WATERMARK_TABLE_PARTITION + _partitionId);
  }

  /// Returns the TTL watermark last persisted to disk, as computed by getWatermarkToPersist(). The validDocIds
  /// snapshots on disk are up to date for all the segments out of TTL against it, while they can be stale for the
  /// segments out of TTL only against the watermark in memory.
  protected double getPersistedWatermark() {
    return _persistedWatermark;
  }

  @VisibleForTesting
  double getWatermark() {
    return _largestSeenComparisonValue.get();
  }

  /// Sets the watermark as if it was loaded from the persisted watermark file.
  @VisibleForTesting
  void setWatermark(double watermark) {
    _largestSeenComparisonValue.set(watermark);
    _persistedWatermark = watermark;
  }

  @Override
  public void removeExpiredPrimaryKeys() {
    if (!isTTLEnabled()) {
      return;
    }
    if (!startOperation()) {
      _logger.info("Skip removing expired primary keys because metadata manager is already stopped");
      return;
    }
    try {
      long startTime = System.currentTimeMillis();
      doRemoveExpiredPrimaryKeys();
      long duration = System.currentTimeMillis() - startTime;
      _serverMetrics.addTimedTableValue(_tableNameWithType, ServerTimer.UPSERT_REMOVE_EXPIRED_PRIMARY_KEYS_TIME_MS,
          duration, TimeUnit.MILLISECONDS);
    } finally {
      finishOperation();
    }
  }

  protected abstract void revertAndRemoveSegment(IndexSegment segment,
      Iterator<Map.Entry<Integer, PrimaryKey>> primaryKeyIterator);

  /// Removes all primary keys that have comparison value smaller than (largestSeenComparisonValue - TTL).
  protected abstract void doRemoveExpiredPrimaryKeys();

  protected synchronized boolean startOperation() {
    if (_stopped || _numPendingOperations == 0) {
      return false;
    }
    _numPendingOperations++;
    return true;
  }

  protected synchronized void finishOperation() {
    _numPendingOperations--;
    if (_numPendingOperations == 0) {
      notifyAll();
    }
  }

  @Override
  public synchronized void stop() {
    if (_stopped) {
      _logger.warn("Metadata manager is already stopped");
      return;
    }
    _stopped = true;
    _numPendingOperations--;
    _logger.info("Stopped the metadata manager with {} pending operations, current primary key count: {}",
        _numPendingOperations, getNumPrimaryKeys());
  }

  @Override
  public synchronized void close()
      throws IOException {
    Preconditions.checkState(_stopped, "Must stop the metadata manager before closing it");
    if (_closed) {
      _logger.warn("Metadata manager is already closed");
      return;
    }
    _closed = true;
    _logger.info("Closing the metadata manager");
    while (_numPendingOperations != 0) {
      _logger.info("Waiting for {} pending operations to finish", _numPendingOperations);
      try {
        wait();
      } catch (InterruptedException e) {
        throw new RuntimeException(
            String.format("Interrupted while waiting for %d pending operations to finish", _numPendingOperations), e);
      }
    }
    doClose();
    // We don't remove the segment from the metadata manager when
    // it's closed. This was done to make table deletion faster. Since we don't remove the segment, we never decrease
    // the primary key count. So, we set the primary key count to 0 here.
    updatePrimaryKeyGauge(0);
    _logger.info("Closed the metadata manager");
  }

  /// The same R/WLock is used by the two consistency modes, but they are independent:
  /// - For sync mode, upsert threads take WLock to make updates on two segments' bitmaps atomically, and query threads
  ///   take RLock when to access the segment bitmaps.
  /// - For snapshot mode, upsert threads take RLock to make updates on segments' bitmaps so that they can be
  ///   synchronized with threads taking the snapshot of bitmaps, which take the WLock.
  protected void replaceDocId(IndexSegment newSegment, ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, IndexSegment oldSegment, int oldDocId, int newDocId,
      RecordInfo recordInfo) {
    if (_upsertViewManager == null) {
      UpsertUtils.doRemoveDocId(oldSegment, oldDocId);
      UpsertUtils.doAddDocId(validDocIds, queryableDocIds, newDocId, recordInfo);
    } else {
      _upsertViewManager.replaceDocId(newSegment, validDocIds, queryableDocIds, oldSegment, oldDocId, newDocId,
          recordInfo);
    }
    trackUpdatedSegmentsSinceLastSnapshot(oldSegment);
  }

  /// There is no need to take the R/WLock to update single bitmap, as all methods to update the bitmap is synchronized.
  /// But for upsertViewBatchRefresh to work correctly, we need to block updates on bitmaps while doing batch refresh,
  /// which takes WLock. So wrap bitmap update logic inside RLock to allow concurrent updates but to be blocked when
  /// there is thread doing batch refresh, i.e. to take copies of all bitmaps.
  protected void replaceDocId(IndexSegment segment, ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, int oldDocId, int newDocId, RecordInfo recordInfo) {
    if (_upsertViewManager == null) {
      UpsertUtils.doReplaceDocId(validDocIds, queryableDocIds, oldDocId, newDocId, recordInfo);
    } else {
      _upsertViewManager.replaceDocId(segment, validDocIds, queryableDocIds, oldDocId, newDocId, recordInfo);
    }
  }

  protected void addDocId(IndexSegment segment, ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, int docId, RecordInfo recordInfo) {
    if (_upsertViewManager == null) {
      UpsertUtils.doAddDocId(validDocIds, queryableDocIds, docId, recordInfo);
    } else {
      _upsertViewManager.addDocId(segment, validDocIds, queryableDocIds, docId, recordInfo);
    }
  }

  protected void removeDocId(IndexSegment segment, int docId) {
    if (_upsertViewManager == null) {
      UpsertUtils.doRemoveDocId(segment, docId);
    } else {
      _upsertViewManager.removeDocId(segment, docId);
    }
    trackUpdatedSegmentsSinceLastSnapshot(segment);
  }

  /// Puts back the mark a failed snapshot of the segment dropped, keeping any mark a writer added since.
  private void restoreSnapshotMark(ImmutableSegmentImpl segment, @Nullable Double mark) {
    if (mark != null) {
      _updatedSegmentMaxComparisonValues.putIfAbsent(segment, mark);
    }
  }

  protected void trackUpdatedSegmentsSinceLastSnapshot(IndexSegment segment) {
    if (_enableSnapshot && segment instanceof ImmutableSegmentImpl immutableSegment) {
      markUpdatedForSnapshot(immutableSegment);
    }
  }

  private void markUpdatedForSnapshot(ImmutableSegmentImpl segment) {
    // Every loaded TTL segment had its maximum cached before its rows were processed. Publish that value with the
    // marker so a snapshot never has to read metadata from a segment destroyed during this update.
    Double cachedMax = _metadataTTL > 0 ? _segmentMaxComparisonValues.get(segment) : null;
    if (_updatedSegmentMaxComparisonValues.putIfAbsent(segment,
        cachedMax != null ? cachedMax : TTL_WATERMARK_NOT_SET) != null
        || _metadataTTL <= 0 || cachedMax != null || !segment.tryAcquireReadLock()) {
      return;
    }
    try {
      _updatedSegmentMaxComparisonValues.replace(segment, TTL_WATERMARK_NOT_SET, getMaxComparisonValue(segment));
    } finally {
      segment.releaseReadLock();
    }
  }

  /// Tracks the segment as updated since the last snapshot, and as a segment with snapshot when its validDocIds
  /// snapshot file already exists on disk. No-op when snapshot is not enabled.
  ///
  /// The segment is added to [#_segmentsWithSnapshot] before [#_updatedSegmentsSinceLastSnapshot] because the
  /// snapshot flow checks the updated set before the with-snapshot set, so observing the updated marker guarantees
  /// observing the with-snapshot membership as well, and a segment can never be misclassified as without snapshot
  /// while its snapshot file is on disk.
  protected void trackSegmentForSnapshot(ImmutableSegmentImpl segment) {
    if (!_enableSnapshot) {
      return;
    }
    if (hasValidDocIdsSnapshotFile(segment)) {
      _segmentsWithSnapshot.add(segment);
    }
    markUpdatedForSnapshot(segment);
  }

  /// Removes the segment from all the tracking sets. The segment is removed eagerly instead of waiting for the next
  /// snapshot round to clean it up, to not keep stale segment object references around.
  protected void untrackSegment(IndexSegment segment) {
    removeFromTrackingSets(segment);
  }

  private void removeFromTrackingSets(IndexSegment segment) {
    _trackedSegments.remove(segment);
    _updatedSegmentsSinceLastSnapshot.remove(segment);
    _segmentsWithSnapshot.remove(segment);
  }

  /// Returns `true` when the segment has the validDocIds snapshot file on disk. The queryableDocIds snapshot file is
  /// not checked because only the validDocIds snapshots are unioned across segments during preload, so only their
  /// staleness can break the disjointness of the snapshots kept on disk. Both snapshot files are always persisted
  /// together, so a missing queryableDocIds snapshot file gets recreated the next time the segment's snapshot is
  /// taken.
  protected boolean hasValidDocIdsSnapshotFile(ImmutableSegmentImpl segment) {
    return segment.hasSnapshotFile(V1Constants.VALID_DOC_IDS_ON_DISK_BITMAP_FILE_NAME);
  }

  protected void doClose()
      throws IOException {
  }

  @Nullable
  @Override
  public UpsertViewManager getUpsertViewManager() {
    return _upsertViewManager;
  }

  @Override
  public void trackSegmentForUpsertView(IndexSegment segment) {
    if (_upsertViewManager != null) {
      _upsertViewManager.trackSegment(segment);
    }
  }

  @Override
  public void untrackSegmentForUpsertView(IndexSegment segment) {
    if (_upsertViewManager != null) {
      _upsertViewManager.untrackSegment(segment);
    }
  }

  /// Blocks destroy() of an immutable segment while the caller reads its columns through a cached reference. Returns
  /// false once the segment is destroyed. Consuming segments always succeed: their consumer keeps them alive
  /// while the table runs, though not during shutdown, which destroys segments without draining operations.
  /// Liveness is keyed on the segment object on purpose: the TableDataManager registers a replaced segment only after
  /// replaceSegment(), so a name based lookup would report the live new segment as gone for the whole replace.
  protected static boolean tryAcquireSegmentReadLock(IndexSegment segment) {
    return !(segment instanceof ImmutableSegmentImpl immutableSegment) || immutableSegment.tryAcquireReadLock();
  }

  protected static void releaseSegmentReadLock(IndexSegment segment) {
    if (segment instanceof ImmutableSegmentImpl immutableSegment) {
      immutableSegment.releaseReadLock();
    }
  }

  @Override
  public void trackNewlyAddedSegment(String segmentName) {
    if (_newSegmentTrackingTimeMs > 0) {
      _newlyAddedSegments.put(segmentName, System.currentTimeMillis() + _newSegmentTrackingTimeMs);
      if (_logger.isDebugEnabled()) {
        _logger.debug("Tracked newly added segments: {}", _newlyAddedSegments);
      }
    }
  }

  public Set<String> getNewlyAddedSegments() {
    if (_newSegmentTrackingTimeMs > 0) {
      // Untrack stale segments at query time. The overhead should be limited as the tracking map should be very small.
      long nowMs = System.currentTimeMillis();
      _newlyAddedSegments.values().removeIf(v -> v < nowMs);
      return _newlyAddedSegments.keySet();
    }
    return Set.of();
  }

  /// Returns the ZooKeeper update time for upsert consistency.
  /// For realtime table, this refers to the time set by the controller when creating new consuming segment.
  /// For offline table, this refers to the segment push time.
  /// This is used to ensure consistent creation time across replicas for upsert operations.
  /// @return ZK push time or creation time in milliseconds, or Long.MIN_VALUE if not set
  protected long getAuthoritativeUpdateOrCreationTime(IndexSegment segment) {
    SegmentMetadata segmentMetadata = segment.getSegmentMetadata();
    if (segmentMetadata instanceof SegmentMetadataImpl segmentMetadataImpl) {
      if (_tableType == TableType.OFFLINE) {
        long zkPushTime = segmentMetadataImpl.getZkPushTime();
        if (zkPushTime != Long.MIN_VALUE) {
          return zkPushTime;
        }
      }
      long zkCreationTime = segmentMetadataImpl.getZkCreationTime();
      if (zkCreationTime != Long.MIN_VALUE) {
        return zkCreationTime;
      }
    }
    // Fall back to local creation time if ZK creation time is not set
    return segmentMetadata.getIndexCreationTime();
  }

  protected abstract int getPrevKeyToRecordLocationSize();

  protected boolean hasPrevKeyToRecordLocations() {
    return getPrevKeyToRecordLocationSize() > 0;
  }

  protected abstract void clearPrevKeyToRecordLocation();
}
