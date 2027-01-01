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
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.segment.readers.LazyRow;
import org.apache.pinot.segment.local.segment.readers.PrimaryKeyReader;
import org.apache.pinot.segment.local.utils.HashUtils;
import org.apache.pinot.segment.local.utils.SegmentLocks;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// Implementation of [PartitionUpsertMetadataManager] that is backed by a [ConcurrentHashMap] and ensures
/// consistent deletions. This should be used when the table is configured with 'enableDeletedKeysCompactionConsistency'
/// set to true.
///
/// Consistent deletion ensures that when deletedKeysTTL is enabled with UpsertCompaction, the key metadata is
/// removed from the HashMap only after all other records in the old segments are compacted. This guarantees
/// data consistency. Without this, there can be a scenario where a deleted record is compacted first, while an
/// old record remains non-compacted in a previous segment. During a server restart, this could lead to the old
/// record reappearing. For the end-user, this would result in a data loss or inconsistency scenario, as the
/// record was marked for deletion.
@SuppressWarnings({"rawtypes", "unchecked"})
@ThreadSafe
public class ConcurrentMapPartitionUpsertMetadataManagerForConsistentDeletes
    extends BasePartitionUpsertMetadataManager {

  @VisibleForTesting
  final ConcurrentHashMap<Object, ConcurrentMapPartitionUpsertMetadataManagerForConsistentDeletes.RecordLocation>
      _primaryKeyToRecordLocationMap = new ConcurrentHashMap<>();

  @VisibleForTesting
  final ConcurrentHashMap<Object, ConcurrentMapPartitionUpsertMetadataManagerForConsistentDeletes.RecordLocation>
      _previousKeyToRecordLocationMap = new ConcurrentHashMap<>();

  // Used to initialize a reference to previous row for merging in partial upsert
  private final LazyRow _reusePreviousRow = new LazyRow();
  private final Map<String, Object> _reuseMergeResultHolder = new HashMap<>();

  // Doc ids of the records that a failed add counted in the distinct segment counts, keyed by the segment. The add did
  // not reach the other keys of the segment, so removing the segment discounts only the keys of these records.
  private final Map<IndexSegment, MutableRoaringBitmap> _countedDocIdsOfFailedAdds = new ConcurrentHashMap<>();

  public ConcurrentMapPartitionUpsertMetadataManagerForConsistentDeletes(String tableNameWithType, int partitionId,
      UpsertContext context) {
    super(tableNameWithType, partitionId, context);
  }

  @Override
  protected long getNumPrimaryKeys() {
    return _primaryKeyToRecordLocationMap.size();
  }

  /// De-duplicates the records by primary key before adding them, so that the segment counts each key once, the same
  /// as removing the segment discounts each key once. When adding a new segment fails, keeps the doc ids of the records
  /// the add counted, so that removing the segment discounts only their keys.
  @Override
  protected void doAddOrReplaceSegment(ImmutableSegmentImpl segment, ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, Iterator<RecordInfo> recordInfoIterator,
      @Nullable IndexSegment oldSegment, @Nullable MutableRoaringBitmap validDocIdsForOldSegment) {
    if (oldSegment != null) {
      addOrReplaceRecords(segment, validDocIds, queryableDocIds,
          resolveComparisonTies(recordInfoIterator, _hashFunction), oldSegment, validDocIdsForOldSegment);
      return;
    }
    CountingRecordInfoIterator countingIterator = null;
    try {
      countingIterator = new CountingRecordInfoIterator(getDeduplicatedRecordInfos(recordInfoIterator, _hashFunction));
      addOrReplaceRecords(segment, validDocIds, queryableDocIds, countingIterator, null, null);
    } catch (Throwable t) {
      _countedDocIdsOfFailedAdds.put(segment,
          countingIterator != null ? countingIterator.getCountedDocIds() : new MutableRoaringBitmap());
      throw t;
    }
  }

  private void addOrReplaceRecords(ImmutableSegmentImpl segment, ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, Iterator<RecordInfo> recordInfoIterator,
      @Nullable IndexSegment oldSegment, @Nullable MutableRoaringBitmap validDocIdsForOldSegment) {
    String segmentName = segment.getSegmentName();
    segment.enableUpsert(this, validDocIds, queryableDocIds);

    AtomicInteger numKeysInWrongSegment = new AtomicInteger();
    while (recordInfoIterator.hasNext()) {
      RecordInfo recordInfo = recordInfoIterator.next();
      int newDocId = recordInfo.getDocId();
      Comparable newComparisonValue = recordInfo.getComparisonValue();
      _primaryKeyToRecordLocationMap.compute(HashUtils.hashPrimaryKey(recordInfo.getPrimaryKey(), _hashFunction),
          (primaryKey, currentRecordLocation) -> {
            if (currentRecordLocation != null) {
              // Existing primary key
              IndexSegment currentSegment = currentRecordLocation.getSegment();
              int currentDocId = currentRecordLocation.getDocId();
              Comparable currentComparisonValue = currentRecordLocation.getComparisonValue();
              int comparisonResult = newComparisonValue.compareTo(currentComparisonValue);
              int currentDistinctSegmentCount = currentRecordLocation.getDistinctSegmentCount();

              // The current record is in the same segment
              // Update the record location when there is a tie to keep the newer record. Note that the record info
              // iterator will return records with incremental doc ids.
              if (currentSegment == segment) {
                if (comparisonResult >= 0) {
                  replaceDocId(segment, validDocIds, queryableDocIds, currentDocId, newDocId, recordInfo);
                  return new RecordLocation(segment, newDocId, newComparisonValue, currentDistinctSegmentCount);
                } else {
                  return currentRecordLocation;
                }
              }

              // The current record is in an old segment being replaced
              // This could happen when committing a consuming segment, or reloading a completed segment. In this
              // case, we want to update the record location when there is a tie because the record locations should
              // point to the new added segment instead of the old segment being replaced. Also, do not update the valid
              // doc ids for the old segment because it has not been replaced yet. We pass in an optional valid doc ids
              // snapshot for the old segment, which can be updated and used to track the docs not replaced yet.
              if (currentSegment == oldSegment) {
                if (comparisonResult >= 0) {
                  if (validDocIdsForOldSegment == null && oldSegment != null && oldSegment.getValidDocIds() != null) {
                    // Update the old segment's bitmap in place if a copy of the bitmap was not provided.
                    replaceDocId(segment, validDocIds, queryableDocIds, oldSegment, currentDocId, newDocId, recordInfo);
                  } else {
                    addDocId(segment, validDocIds, queryableDocIds, newDocId, recordInfo);
                    if (validDocIdsForOldSegment != null) {
                      validDocIdsForOldSegment.remove(currentDocId);
                    }
                  }
                  if (_context.isTableTypeInconsistentDuringConsumption()
                      && currentSegment instanceof MutableSegment) {
                    _previousKeyToRecordLocationMap.remove(primaryKey);
                  }
                  return new RecordLocation(segment, newDocId, newComparisonValue,
                      RecordLocation.incrementSegmentCount(currentDistinctSegmentCount));
                } else {
                  if (_context.isTableTypeInconsistentDuringConsumption()) {
                    RecordLocation prevRecordLocation = _previousKeyToRecordLocationMap.get(primaryKey);
                    if (currentSegment instanceof MutableSegment && (prevRecordLocation == null
                        || newComparisonValue.compareTo(prevRecordLocation.getComparisonValue()) >= 0)) {
                      RecordLocation newRecordLocation =
                          new RecordLocation(segment, newDocId, newComparisonValue, currentDistinctSegmentCount);
                      _previousKeyToRecordLocationMap.put(primaryKey, newRecordLocation);
                    }
                  }
                  return new RecordLocation(currentSegment, currentDocId, currentComparisonValue,
                      RecordLocation.incrementSegmentCount(currentDistinctSegmentCount));
                }
              }

              // This should not happen because the previously replaced segment should have all keys removed. We still
              // handle it here, and also track the number of keys not properly replaced previously.
              String currentSegmentName = currentSegment.getSegmentName();
              if (currentSegmentName.equals(segmentName)) {
                numKeysInWrongSegment.getAndIncrement();
                if (comparisonResult >= 0) {
                  addDocId(segment, validDocIds, queryableDocIds, newDocId, recordInfo);
                  if (_context.isTableTypeInconsistentDuringConsumption() && currentSegment instanceof MutableSegment) {
                    _previousKeyToRecordLocationMap.remove(primaryKey);
                  }
                  return new RecordLocation(segment, newDocId, newComparisonValue,
                      RecordLocation.incrementSegmentCount(currentDistinctSegmentCount));
                } else {
                  if (_context.isTableTypeInconsistentDuringConsumption()) {
                    RecordLocation prevRecordLocation = _previousKeyToRecordLocationMap.get(primaryKey);
                    if (currentSegment instanceof MutableSegment && (prevRecordLocation == null
                        || newComparisonValue.compareTo(prevRecordLocation.getComparisonValue()) >= 0)) {
                      RecordLocation newRecordLocation =
                          new RecordLocation(segment, newDocId, newComparisonValue, currentDistinctSegmentCount);
                      _previousKeyToRecordLocationMap.put(primaryKey, newRecordLocation);
                    }
                  }
                  return currentRecordLocation;
                }
              }

              // The current record is in a different segment
              // Update the record location when getting a newer comparison value, or the value is the same as the
              // current value, but the segment has a larger sequence number (the segment is newer than the current
              // segment).
              if (comparisonResult > 0 || (comparisonResult == 0 && shouldReplaceOnComparisonTie(segmentName,
                  currentSegmentName, getAuthoritativeUpdateOrCreationTime(segment),
                  getAuthoritativeUpdateOrCreationTime(currentSegment)))) {
                replaceDocId(segment, validDocIds, queryableDocIds, currentSegment, currentDocId, newDocId, recordInfo);
                if (_context.isTableTypeInconsistentDuringConsumption() && currentSegment instanceof MutableSegment) {
                  _previousKeyToRecordLocationMap.remove(primaryKey);
                }
                return new RecordLocation(segment, newDocId, newComparisonValue,
                    RecordLocation.incrementSegmentCount(currentDistinctSegmentCount));
              } else {
                if (_context.isTableTypeInconsistentDuringConsumption()) {
                  RecordLocation prevRecordLocation = _previousKeyToRecordLocationMap.get(primaryKey);
                  if (currentSegment instanceof MutableSegment && (prevRecordLocation == null
                      || newComparisonValue.compareTo(prevRecordLocation.getComparisonValue()) >= 0)) {
                    RecordLocation newRecordLocation =
                        new RecordLocation(segment, newDocId, newComparisonValue, currentDistinctSegmentCount);
                    _previousKeyToRecordLocationMap.put(primaryKey, newRecordLocation);
                  }
                }
                return new RecordLocation(currentSegment, currentDocId, currentComparisonValue,
                    RecordLocation.incrementSegmentCount(currentDistinctSegmentCount));
              }
            } else {
              // New primary key
              addDocId(segment, validDocIds, queryableDocIds, newDocId, recordInfo);
              return new RecordLocation(segment, newDocId, newComparisonValue, 1);
            }
          });
    }
    int numKeys = numKeysInWrongSegment.get();
    if (numKeys > 0) {
      _logger.warn("Found {} primary keys in the wrong segment when adding segment: {}", numKeys, segmentName);
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.UPSERT_KEYS_IN_WRONG_SEGMENT, numKeys);
    }
  }

  @Override
  protected void addSegmentWithoutUpsert(ImmutableSegmentImpl segment, ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, Iterator<RecordInfo> recordInfoIterator) {
    throw new UnsupportedOperationException("Consistent-deletion does not support preloading of segments.");
  }

  @Override
  public void removeSegment(IndexSegment segment) {
    super.removeSegment(segment);
    // The removal skips a segment whose add failed because it is not tracked, so drop its counted doc ids here
    _countedDocIdsOfFailedAdds.remove(segment);
  }

  @Override
  protected void doRemoveSegment(IndexSegment segment) {
    String segmentName = segment.getSegmentName();
    _logger.info("Removing {} segment: {}, current primary key count: {}",
        segment instanceof ImmutableSegment ? "immutable" : "mutable", segmentName, getNumPrimaryKeys());
    long startTimeMs = System.currentTimeMillis();
    // For ConsistentDeletes, we need to iterate over ALL docs in the segment (not just valid ones)
    // to properly decrement distinctSegmentCount for every key that was ever in the segment. If adding the segment
    // failed, only the docs it counted are iterated.
    MutableRoaringBitmap countedDocIdsOfFailedAdd = _countedDocIdsOfFailedAdds.remove(segment);
    try (PrimaryKeyReader primaryKeyReader = new PrimaryKeyReader(segment, _primaryKeyColumns)) {
      if (shouldRevertMetadataOnInconsistency(segment)) {
        revertAndRemoveSegment(segment,
            UpsertUtils.getRecordIterator(primaryKeyReader, segment.getSegmentMetadata().getTotalDocs()));
      } else if (countedDocIdsOfFailedAdd != null) {
        removeSegment(segment, UpsertUtils.getPrimaryKeyIterator(primaryKeyReader, countedDocIdsOfFailedAdd));
      } else {
        removeSegment(segment,
            UpsertUtils.getPrimaryKeyIterator(primaryKeyReader, segment.getSegmentMetadata().getTotalDocs()));
      }
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Caught exception while removing segment: %s, table: %s", segment.getSegmentName(),
              _tableNameWithType), e);
    }
    // Update metrics
    long numPrimaryKeys = getNumPrimaryKeys();
    updatePrimaryKeyGauge(numPrimaryKeys);
    _logger.info("Finished removing segment: {} in {}ms, current primary key count: {}", segmentName,
        System.currentTimeMillis() - startTimeMs, numPrimaryKeys);
  }

  protected void removeSegment(IndexSegment segment, MutableRoaringBitmap validDocIds) {
    try (PrimaryKeyReader primaryKeyReader = new PrimaryKeyReader(segment, _primaryKeyColumns)) {
      if (shouldRevertMetadataOnInconsistency(segment)) {
        revertAndRemoveSegment(segment, UpsertUtils.getRecordIterator(primaryKeyReader, validDocIds));
      } else {
        removeSegment(segment, UpsertUtils.getPrimaryKeyIterator(primaryKeyReader, validDocIds));
      }
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Caught exception while removing segment: %s, table: %s, message: %s", segment.getSegmentName(),
              _tableNameWithType, e.getMessage()), e);
    }
  }

  @Override
  public void replaceSegment(ImmutableSegment segment, @Nullable ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, @Nullable Iterator<RecordInfo> recordInfoIterator,
      IndexSegment oldSegment) {
    String segmentName = segment.getSegmentName();
    Lock segmentLock = SegmentLocks.getSegmentLock(_tableNameWithType, segmentName);
    segmentLock.lock();
    try {
      MutableRoaringBitmap validDocIdsForOldSegment =
          oldSegment.getValidDocIds() != null ? oldSegment.getValidDocIds().getMutableRoaringBitmap() : null;
      if (recordInfoIterator != null) {
        Preconditions.checkArgument(segment instanceof ImmutableSegmentImpl,
            "Got unsupported segment implementation: {} for segment: {}, table: {}", segment.getClass(), segmentName,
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
      if (validDocIdsForOldSegment != null && !validDocIdsForOldSegment.isEmpty()) {
        if (shouldRevertMetadataOnInconsistency(oldSegment)) {
          revertSegmentUpsertMetadata(oldSegment, segmentName, validDocIdsForOldSegment);
          return;
        }
        _logger.warn("Found {} primary keys not replaced for segment: {}",
            validDocIdsForOldSegment.getCardinality(), segmentName);
        updateInconsistentRowsMetric(validDocIdsForOldSegment.getCardinality());
      }
      // we want to always remove a segment in case of enableDeletedKeysCompactionConsistency = true
      // this is to account for the removal of primary-key in the to-be-removed segment and reduce
      // distinctSegmentCount by 1
      doRemoveSegment(oldSegment);
    } finally {
      segmentLock.unlock();
    }
  }

  @Override
  protected void removeSegment(IndexSegment segment, Iterator<PrimaryKey> primaryKeyIterator) {
    // We need to decrease the distinctSegmentCount for each unique primary key in this deleting segment by 1
    // as the occurrence of the key in this segment is being removed. We are taking a set of unique primary keys
    // to avoid double counting the same key in the same segment.
    Set<Object> uniquePrimaryKeys = new HashSet<>();
    while (primaryKeyIterator.hasNext()) {
      PrimaryKey primaryKey = primaryKeyIterator.next();
      _primaryKeyToRecordLocationMap.computeIfPresent(HashUtils.hashPrimaryKey(primaryKey, _hashFunction),
          (pk, recordLocation) -> {
            if (recordLocation.getSegment() == segment) {
              if (_context.isTableTypeInconsistentDuringConsumption() && segment instanceof MutableSegment) {
                _previousKeyToRecordLocationMap.remove(pk);
              }
              return null;
            }
            if (!uniquePrimaryKeys.add(pk)) {
              return recordLocation;
            }
            return new RecordLocation(recordLocation.getSegment(), recordLocation.getDocId(),
                recordLocation.getComparisonValue(),
                RecordLocation.decrementSegmentCount(recordLocation.getDistinctSegmentCount()));
          });
    }
  }

  @Override
  protected void revertAndRemoveSegment(IndexSegment segment,
      Iterator<Map.Entry<Integer, PrimaryKey>> primaryKeyIterator) {
    // We need to decrease the distinctSegmentCount for each unique primary key in this deleting segment by 1
    // as the occurrence of the key in this segment is being removed. We are taking a set of unique primary keys
    // to avoid double counting the same key in the same segment.
    Set<Object> uniquePrimaryKeys = new HashSet<>();
    while (primaryKeyIterator.hasNext()) {
      Map.Entry<Integer, PrimaryKey> primaryKeyEntry = primaryKeyIterator.next();
      PrimaryKey primaryKey = primaryKeyEntry.getValue();
      int docId = primaryKeyEntry.getKey();
      _primaryKeyToRecordLocationMap.computeIfPresent(HashUtils.hashPrimaryKey(primaryKey, _hashFunction),
          (pk, recordLocation) -> {
            if (recordLocation.getSegment() == segment) {
              RecordLocation prevLocation = _previousKeyToRecordLocationMap.remove(pk);
              if (prevLocation == null) {
                return null;
              }
              // Revert to previous segment location
              IndexSegment prevSegment = prevLocation.getSegment();
              // Read lock: prevSegment cannot be destroyed while its columns are read
              if (!tryAcquireSegmentReadLock(prevSegment)) {
                _logger.debug("Previous segment: {} is destroyed while reconciling metadata for segment: {}, "
                    + "dropping primary key instead of reverting to it", prevSegment.getSegmentName(),
                    segment.getSegmentName());
                return null;
              }
              try {
                ThreadSafeMutableRoaringBitmap prevValidDocIds = prevSegment.getValidDocIds();
                if (prevValidDocIds != null) {
                  try (UpsertUtils.RecordInfoReader recordInfoReader = new UpsertUtils.RecordInfoReader(prevSegment,
                      _primaryKeyColumns, _comparisonColumns, _deleteRecordColumn)) {
                    int prevDocId = prevLocation.getDocId();
                    RecordInfo recordInfo = recordInfoReader.getRecordInfo(prevDocId);
                    replaceDocId(prevSegment, prevValidDocIds, prevSegment.getQueryableDocIds(), segment, docId,
                        prevDocId, recordInfo);
                    if (!uniquePrimaryKeys.add(pk)) {
                      return prevLocation;
                    }
                    return new RecordLocation(prevLocation.getSegment(), prevLocation.getDocId(),
                        prevLocation.getComparisonValue(),
                        RecordLocation.decrementSegmentCount(prevLocation.getDistinctSegmentCount()));
                  } catch (Exception e) {
                    _logger.error("UPSERT_METADATA_REVERT_FAILED: segment={}. Failed to revert to previous segment: "
                        + "{}, removing key", segment.getSegmentName(), prevSegment.getSegmentName(), e);
                    _serverMetrics.addMeteredTableValue(_tableNameWithType,
                        ServerMeter.UPSERT_METADATA_REVERT_FAILURES, 1);
                    return null;
                  }
                } else {
                  // Should not happen
                  _logger.error("UPSERT_METADATA_REVERT_FAILED: segment={}. Failed to find valid doc ids in previous "
                      + "segment: {}, removing key", segment.getSegmentName(), prevSegment.getSegmentName());
                  _serverMetrics.addMeteredTableValue(_tableNameWithType,
                      ServerMeter.UPSERT_METADATA_REVERT_FAILURES, 1);
                  return null;
                }
              } finally {
                releaseSegmentReadLock(prevSegment);
              }
            } else if (recordLocation.getSegment() instanceof ImmutableSegmentImpl) {
              // The consuming segment's key is in a different immutable segment
              _previousKeyToRecordLocationMap.remove(pk);
            } else {
              _logger.warn("UPSERT_METADATA_REVERT_FAILED: segment={}. Consuming segment: {} has added the primary "
                      + "key for docId: {}, suggesting that consumption is occurring concurrently with segment "
                      + "replacement, which is undesirable for consistency between replicas for the table: {}.",
                  segment.getSegmentName(), recordLocation.getSegment().getSegmentName(), primaryKeyEntry.getKey(),
                  _tableNameWithType);
              _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.UPSERT_METADATA_REVERT_FAILURES, 1);
            }
            if (!uniquePrimaryKeys.add(pk)) {
              return recordLocation;
            }
            return new RecordLocation(recordLocation.getSegment(), recordLocation.getDocId(),
                recordLocation.getComparisonValue(),
                RecordLocation.decrementSegmentCount(recordLocation.getDistinctSegmentCount()));
          });
    }
  }

  @Override
  public void doRemoveExpiredPrimaryKeys() {
    AtomicInteger numTotalKeysMarkForDeletion = new AtomicInteger();
    AtomicInteger numDeletedTTLKeysRemoved = new AtomicInteger();
    AtomicInteger numDeletedKeysWithinTTLWindow = new AtomicInteger();
    AtomicInteger numDeletedTTLKeysInMultipleSegments = new AtomicInteger();
    double largestSeenComparisonValue = _largestSeenComparisonValue.get();
    double deletedKeysThreshold =
        _deletedKeysTTL > 0 ? largestSeenComparisonValue - _deletedKeysTTL : Double.NEGATIVE_INFINITY;
    _primaryKeyToRecordLocationMap.forEach((primaryKey, recordLocation) -> {
      double comparisonValue = ((Number) recordLocation.getComparisonValue()).doubleValue();
      // We need to verify that the record belongs to only one segment. If a record is part of multiple segments,
      // an issue can arise where the upsert compaction might first process the segment containing the delete record
      // while the previous segment(s) are not compacted. Upon restart, this can inadvertently revive the key
      // that was originally marked for deletion.
      if (_deletedKeysTTL > 0) {
        ThreadSafeMutableRoaringBitmap currentQueryableDocIds = recordLocation.getSegment().getQueryableDocIds();
        // if key not part of queryable doc id, it means it is deleted
        if (currentQueryableDocIds != null && !currentQueryableDocIds.contains(recordLocation.getDocId())) {
          numTotalKeysMarkForDeletion.getAndIncrement();
          if (comparisonValue >= deletedKeysThreshold) {
            // If key is within the TTL window, do not remove it from the primary hashmap
            numDeletedKeysWithinTTLWindow.getAndIncrement();
          } else if (recordLocation.getDistinctSegmentCount() > 1) {
            // If key is part of multiple segments, do not remove it from the primary hashmap
            numDeletedTTLKeysInMultipleSegments.getAndIncrement();
          } else {
            // delete key from primary hashmap
            _primaryKeyToRecordLocationMap.remove(primaryKey, recordLocation);
            removeDocId(recordLocation.getSegment(), recordLocation.getDocId());
            numDeletedTTLKeysRemoved.getAndIncrement();
          }
        }
      }
    });

    // Update metrics
    updatePrimaryKeyGauge();
    int numTotalKeysMarkedForDeletion = numTotalKeysMarkForDeletion.get();
    if (numTotalKeysMarkedForDeletion > 0) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.TOTAL_KEYS_MARKED_FOR_DELETION,
          numTotalKeysMarkedForDeletion);
    }
    int numDeletedKeysWithinTTLWindowValue = numDeletedKeysWithinTTLWindow.get();
    if (numDeletedKeysWithinTTLWindowValue > 0) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.DELETED_KEYS_WITHIN_TTL_WINDOW,
          numDeletedKeysWithinTTLWindowValue);
    }
    int numDeletedTTLKeysInMultipleSegmentsValue = numDeletedTTLKeysInMultipleSegments.get();
    if (numDeletedTTLKeysInMultipleSegmentsValue > 0) {
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.DELETED_TTL_KEYS_IN_MULTIPLE_SEGMENTS,
          numDeletedTTLKeysInMultipleSegmentsValue);
    }
    int numDeletedTTLKeys = numDeletedTTLKeysRemoved.get();
    if (numDeletedTTLKeys > 0) {
      _logger.info("Deleted {} primary keys based on deletedKeysTTL", numDeletedTTLKeys);
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.DELETED_KEYS_TTL_PRIMARY_KEYS_REMOVED,
          numDeletedTTLKeys);
    }
  }

  @Override
  protected int getPrevKeyToRecordLocationSize() {
    return _previousKeyToRecordLocationMap.size();
  }

  @Override
  protected void clearPrevKeyToRecordLocation() {
    _previousKeyToRecordLocationMap.clear();
  }

  @Override
  public boolean supportsOutOfOrderRecordCheck() {
    // Exact class: a subclass overriding doAddRecord() keeps the addRecord()-first order unless it opts in.
    return getClass() == ConcurrentMapPartitionUpsertMetadataManagerForConsistentDeletes.class;
  }

  @Override
  public boolean isOutOfOrderRecord(RecordInfo recordInfo) {
    if (!startOperation()) {
      return true;
    }
    try {
      RecordLocation current = _primaryKeyToRecordLocationMap.get(
          HashUtils.hashPrimaryKey(recordInfo.getPrimaryKey(), _hashFunction));
      return current != null && recordInfo.getComparisonValue().compareTo(current.getComparisonValue()) < 0;
    } finally {
      finishOperation();
    }
  }

  @Override
  protected boolean doAddRecord(MutableSegment segment, RecordInfo recordInfo) {
    AtomicBoolean isOutOfOrderRecord = new AtomicBoolean(false);
    ThreadSafeMutableRoaringBitmap validDocIds = Objects.requireNonNull(segment.getValidDocIds());
    ThreadSafeMutableRoaringBitmap queryableDocIds = segment.getQueryableDocIds();
    int newDocId = recordInfo.getDocId();
    Comparable newComparisonValue = recordInfo.getComparisonValue();

    _primaryKeyToRecordLocationMap.compute(HashUtils.hashPrimaryKey(recordInfo.getPrimaryKey(), _hashFunction),
        (primaryKey, currentRecordLocation) -> {
          if (currentRecordLocation != null) {
            // Existing primary key
            IndexSegment currentSegment = currentRecordLocation.getSegment();
            // Update the record location when the new comparison value is greater than or equal to the current value.
            // Update the record location when there is a tie to keep the newer record.
            if (newComparisonValue.compareTo(currentRecordLocation.getComparisonValue()) >= 0) {
              int currentDocId = currentRecordLocation.getDocId();
              if (segment == currentSegment) {
                replaceDocId(segment, validDocIds, queryableDocIds, currentDocId, newDocId, recordInfo);
                return new RecordLocation(segment, newDocId, newComparisonValue,
                    currentRecordLocation.getDistinctSegmentCount());
              } else {
                // For consistent ParallelSegmentConsumptionPolicy like DISALLOW_ALWAYS and ALLOW_DURING_BUILD_ONLY,
                // we shouldn't be seeing two mutable segments, so ideally current segment shouldn't point to
                // mutable segment, unless other modes are enabled which could lead to inconsistent behaviour
                if (_context.isTableTypeInconsistentDuringConsumption()
                    && !(currentSegment instanceof MutableSegment)) {
                  _previousKeyToRecordLocationMap.put(primaryKey, currentRecordLocation);
                }
                replaceDocId(segment, validDocIds, queryableDocIds, currentSegment, currentDocId, newDocId, recordInfo);
                return new RecordLocation(segment, newDocId, newComparisonValue,
                    RecordLocation.incrementSegmentCount(currentRecordLocation.getDistinctSegmentCount()));
              }
            } else {
              // Out-of-order record
              handleOutOfOrderEvent(currentRecordLocation.getComparisonValue(), recordInfo.getComparisonValue());
              isOutOfOrderRecord.set(true);
              if (segment == currentSegment) {
                return currentRecordLocation;
              } else {
                // With the order precheck, the consuming segment drops out-of-order records before writing them, so
                // a record reaching here was written: a newer record arrived after the precheck. It occurs in this
                // segment, and removeSegment() will decrement for it, so count it.
                boolean recordDropped = _context.isDropOutOfOrderRecord() && !supportsOutOfOrderRecordCheck();
                return new RecordLocation(currentSegment, currentRecordLocation.getDocId(),
                    currentRecordLocation.getComparisonValue(),
                    recordDropped ? currentRecordLocation.getDistinctSegmentCount()
                        : RecordLocation.incrementSegmentCount(currentRecordLocation.getDistinctSegmentCount()));
              }
            }
          } else {
            // New primary key
            addDocId(segment, validDocIds, queryableDocIds, newDocId, recordInfo);
            return new RecordLocation(segment, newDocId, newComparisonValue, 1);
          }
        });
    // Bump after the record is installed; see ConcurrentMapPartitionUpsertMetadataManager#doAddRecord.
    if (_deletedKeysTTL > 0) {
      updateLargestSeenComparisonValue(((Number) newComparisonValue).doubleValue());
    }

    updatePrimaryKeyGauge();
    return !isOutOfOrderRecord.get();
  }

  @Override
  protected GenericRow doUpdateRecord(GenericRow record, RecordInfo recordInfo) {
    assert _partialUpsertHandler != null;
    _primaryKeyToRecordLocationMap.computeIfPresent(HashUtils.hashPrimaryKey(recordInfo.getPrimaryKey(), _hashFunction),
        (pk, recordLocation) -> {
          // Read the previous record if the following conditions are met:
          // - New record is not a DELETE record
          // - New record is not out-of-order
          // - Previous record is not deleted
          if (!recordInfo.isDeleteRecord()
              && recordInfo.getComparisonValue().compareTo(recordLocation.getComparisonValue()) >= 0) {
            IndexSegment currentSegment = recordLocation.getSegment();
            int currentDocId = recordLocation.getDocId();
            // queryableDocIds is heap backed and outlives destroy(), so a deleted predecessor needs no lock at all.
            ThreadSafeMutableRoaringBitmap currentQueryableDocIds = currentSegment.getQueryableDocIds();
            if (currentQueryableDocIds == null || currentQueryableDocIds.contains(currentDocId)) {
              // Read lock: currentSegment cannot be destroyed while LazyRow reads its columns. A consuming segment
              // needs no lock while the table runs: it is destroyed only after replaceSegment()/removeSegment() has
              // moved or dropped every location pointing at it, and those run under the same per-key compute as this
              // read. Shutdown is the exception, since removeSegment() skips that cleanup once the manager is stopped.
              if (tryAcquireSegmentReadLock(currentSegment)) {
                try {
                  _reusePreviousRow.init(currentSegment, currentDocId);
                  _partialUpsertHandler.merge(_reusePreviousRow, record, _reuseMergeResultHolder);
                } finally {
                  _reuseMergeResultHolder.clear();
                  _reusePreviousRow.clear();
                  releaseSegmentReadLock(currentSegment);
                }
              } else {
                _logger.debug("Current segment: {} is destroyed, storing record without merging the previous row",
                    currentSegment.getSegmentName());
              }
            }
          }
          return recordLocation;
        });
    return record;
  }

  /// Iterates over the de-duplicated records of a segment being added, and tracks how many of them the add counted.
  /// The add processes a record before asking for the next one, so every record returned before the latest call to
  /// [#hasNext()] is counted.
  private static class CountingRecordInfoIterator implements Iterator<RecordInfo> {
    private final Collection<RecordInfo> _recordInfos;
    private final Iterator<RecordInfo> _iterator;
    private int _numReturned;
    private int _numCounted;

    CountingRecordInfoIterator(Collection<RecordInfo> recordInfos) {
      _recordInfos = recordInfos;
      _iterator = recordInfos.iterator();
    }

    @Override
    public boolean hasNext() {
      _numCounted = _numReturned;
      return _iterator.hasNext();
    }

    @Override
    public RecordInfo next() {
      RecordInfo recordInfo = _iterator.next();
      _numReturned++;
      return recordInfo;
    }

    /// Returns the doc ids of the counted records, which iterating the unmodified records again returns first.
    MutableRoaringBitmap getCountedDocIds() {
      MutableRoaringBitmap countedDocIds = new MutableRoaringBitmap();
      Iterator<RecordInfo> iterator = _recordInfos.iterator();
      for (int i = 0; i < _numCounted; i++) {
        countedDocIds.add(iterator.next().getDocId());
      }
      return countedDocIds;
    }
  }

  @VisibleForTesting
  static class RecordLocation {
    private final IndexSegment _segment;
    private final int _docId;
    private final Comparable _comparisonValue;
    // The number of distinct segments in which the record is present. If this count is less than or equal to 1,
    // we proceed to remove the record from the primary hashmap during the deletedKeysTTL process.
    private final int _distinctSegmentCount;

    public RecordLocation(IndexSegment indexSegment, int docId, Comparable comparisonValue, int distinctSegmentCount) {
      _segment = indexSegment;
      _docId = docId;
      _comparisonValue = comparisonValue;
      _distinctSegmentCount = distinctSegmentCount;
    }

    public static int incrementSegmentCount(int count) {
      return count + 1;
    }

    public static int decrementSegmentCount(int count) {
      return count - 1;
    }

    public IndexSegment getSegment() {
      return _segment;
    }

    public int getDocId() {
      return _docId;
    }

    public Comparable getComparisonValue() {
      return _comparisonValue;
    }

    public int getDistinctSegmentCount() {
      return _distinctSegmentCount;
    }
  }
}
