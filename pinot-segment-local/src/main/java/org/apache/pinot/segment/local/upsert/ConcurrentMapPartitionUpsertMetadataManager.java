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
import it.unimi.dsi.fastutil.ints.Int2IntMap;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.pinot.common.metrics.ServerMeter;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.local.segment.readers.LazyRow;
import org.apache.pinot.segment.local.segment.readers.PrimaryKeyReader;
import org.apache.pinot.segment.local.utils.HashUtils;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.MutableSegment;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.PrimaryKey;
import org.roaringbitmap.PeekableIntIterator;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// Implementation of [PartitionUpsertMetadataManager] that is backed by a [ConcurrentHashMap].
@SuppressWarnings({"rawtypes", "unchecked"})
@ThreadSafe
public class ConcurrentMapPartitionUpsertMetadataManager extends BasePartitionUpsertMetadataManager {

  // Used to initialize a reference to previous row for merging in partial upsert
  private final LazyRow _reusePreviousRow = new LazyRow();
  private final Map<String, Object> _reuseMergeResultHolder = new HashMap<>();

  @VisibleForTesting
  final ConcurrentHashMap<Object, RecordLocation> _primaryKeyToRecordLocationMap = new ConcurrentHashMap<>();

  @VisibleForTesting
  final ConcurrentHashMap<Object, RecordLocation> _previousKeyToRecordLocationMap = new ConcurrentHashMap<>();

  /// Undo logs of the replacements in progress, by old segment. See [#undoFailedReplaceSegment].
  private final Map<IndexSegment, ReplaceUndoLog> _replaceUndoLogs = new ConcurrentHashMap<>();

  public ConcurrentMapPartitionUpsertMetadataManager(String tableNameWithType, int partitionId, UpsertContext context) {
    super(tableNameWithType, partitionId, context);
  }

  @Override
  public void replaceSegment(ImmutableSegment segment, IndexSegment oldSegment) {
    _replaceUndoLogs.put(oldSegment, new ReplaceUndoLog());
    try {
      super.replaceSegment(segment, oldSegment);
    } finally {
      _replaceUndoLogs.remove(oldSegment);
    }
  }

  @Override
  protected long getNumPrimaryKeys() {
    return _primaryKeyToRecordLocationMap.size();
  }

  @Override
  protected void doAddOrReplaceSegment(ImmutableSegmentImpl segment, ThreadSafeMutableRoaringBitmap validDocIds,
      @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds, Iterator<RecordInfo> recordInfoIterator,
      @Nullable IndexSegment oldSegment, @Nullable MutableRoaringBitmap validDocIdsForOldSegment) {
    if (_partialUpsertHandler != null) {
      recordInfoIterator = resolveComparisonTies(recordInfoIterator, _hashFunction);
    }
    String segmentName = segment.getSegmentName();
    segment.enableUpsert(this, validDocIds, queryableDocIds);
    ReplaceUndoLog undoLog = oldSegment != null ? _replaceUndoLogs.get(oldSegment) : null;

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
              int comparisonResult = newComparisonValue.compareTo(currentRecordLocation.getComparisonValue());

              // The current record is in the same segment
              // Update the record location when there is a tie to keep the newer record. Note that the record info
              // iterator will return records with incremental doc ids.
              if (currentSegment == segment) {
                if (comparisonResult >= 0) {
                  replaceDocId(segment, validDocIds, queryableDocIds, currentDocId, newDocId, recordInfo);
                  if (undoLog != null) {
                    if (comparisonResult > 0) {
                      // Newer than the key's row before the replacement
                      undoLog._notUndoable = true;
                    } else {
                      int oldDocId = undoLog._movedDocIds.remove(currentDocId);
                      if (oldDocId >= 0) {
                        undoLog._movedDocIds.put(newDocId, oldDocId);
                      }
                    }
                  }
                  return new RecordLocation(segment, newDocId, newComparisonValue);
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
                  if (undoLog != null) {
                    if (comparisonResult > 0) {
                      // Newer than the old segment's row
                      undoLog._notUndoable = true;
                    } else {
                      undoLog._movedDocIds.put(newDocId, currentDocId);
                    }
                  }
                  if (_context.isTableTypeInconsistentDuringConsumption()
                      && currentSegment instanceof MutableSegment) {
                    _previousKeyToRecordLocationMap.remove(primaryKey);
                  }
                  return new RecordLocation(segment, newDocId, newComparisonValue);
                } else {
                  RecordLocation prevRecordLocation = _previousKeyToRecordLocationMap.get(primaryKey);
                  if (_context.isTableTypeInconsistentDuringConsumption() && currentSegment instanceof MutableSegment
                      && (prevRecordLocation == null
                      || newComparisonValue.compareTo(prevRecordLocation.getComparisonValue()) >= 0)) {
                    RecordLocation newRecordLocation = new RecordLocation(segment, newDocId, newComparisonValue);
                    _previousKeyToRecordLocationMap.put(primaryKey, newRecordLocation);
                  }
                  return currentRecordLocation;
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
                  if (undoLog != null) {
                    // Taken from another segment
                    undoLog._notUndoable = true;
                  }
                  return new RecordLocation(segment, newDocId, newComparisonValue);
                } else {
                  RecordLocation prevRecordLocation = _previousKeyToRecordLocationMap.get(primaryKey);
                  if (_context.isTableTypeInconsistentDuringConsumption() && currentSegment instanceof MutableSegment
                      && (prevRecordLocation == null
                      || newComparisonValue.compareTo(prevRecordLocation.getComparisonValue()) >= 0)) {
                    RecordLocation newRecordLocation = new RecordLocation(segment, newDocId, newComparisonValue);
                    _previousKeyToRecordLocationMap.put(primaryKey, newRecordLocation);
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
                if (undoLog != null) {
                  // Taken from another segment
                  undoLog._notUndoable = true;
                }
                return new RecordLocation(segment, newDocId, newComparisonValue);
              } else {
                RecordLocation prevRecordLocation = _previousKeyToRecordLocationMap.get(primaryKey);
                if (_context.isTableTypeInconsistentDuringConsumption() && currentSegment instanceof MutableSegment
                    && (prevRecordLocation == null
                    || newComparisonValue.compareTo(prevRecordLocation.getComparisonValue()) >= 0)) {
                  RecordLocation newRecordLocation = new RecordLocation(segment, newDocId, newComparisonValue);
                  _previousKeyToRecordLocationMap.put(primaryKey, newRecordLocation);
                }
                return currentRecordLocation;
              }
            } else {
              // New primary key
              addDocId(segment, validDocIds, queryableDocIds, newDocId, recordInfo);
              if (undoLog != null) {
                undoLog._notUndoable = true;
              }
              return new RecordLocation(segment, newDocId, newComparisonValue);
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
    segment.enableUpsert(this, validDocIds, queryableDocIds);
    while (recordInfoIterator.hasNext()) {
      RecordInfo recordInfo = recordInfoIterator.next();
      int newDocId = recordInfo.getDocId();
      Comparable newComparisonValue = recordInfo.getComparisonValue();
      addDocId(segment, validDocIds, queryableDocIds, newDocId, recordInfo);
      _primaryKeyToRecordLocationMap.put(HashUtils.hashPrimaryKey(recordInfo.getPrimaryKey(), _hashFunction),
          new RecordLocation(segment, newDocId, newComparisonValue));
    }
  }

  @Override
  protected void removeSegment(IndexSegment segment, Iterator<PrimaryKey> primaryKeyIterator) {
    // Set while the segment is replaced: the replacement removes its keys the new segment did not take
    ReplaceUndoLog undoLog = _replaceUndoLogs.get(segment);
    while (primaryKeyIterator.hasNext()) {
      PrimaryKey primaryKey = primaryKeyIterator.next();
      _primaryKeyToRecordLocationMap.computeIfPresent(HashUtils.hashPrimaryKey(primaryKey, _hashFunction),
          (pk, recordLocation) -> {
            if (recordLocation.getSegment() == segment) {
              if (_context.isTableTypeInconsistentDuringConsumption() && segment instanceof MutableSegment) {
                _previousKeyToRecordLocationMap.remove(pk);
              }
              if (undoLog != null) {
                undoLog._removedDocIds.add(recordLocation.getDocId());
              }
              return null;
            }
            return recordLocation;
          });
    }
  }

  @Override
  protected void revertAndRemoveSegment(IndexSegment segment,
      Iterator<Map.Entry<Integer, PrimaryKey>> primaryKeyIterator) {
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
                    return prevLocation;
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
            return recordLocation;
          });
    }
  }

  @Override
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

  /// Undoes a failed replacement from its undo log, so that the keys of the old segment point at it again:
  ///
  /// - A key moved to the new segment goes back to its row in the old segment. A key that moved on to a newer row
  ///   keeps it, and the old row is invalidated.
  /// - A moved key that left the map keeps out of it. If its row in the new segment is still valid, the metadata TTL
  ///   removed it there, and the old row stays valid. Otherwise the key moved on before it left the map, or the
  ///   deleted keys TTL removed it, and the old row is invalidated.
  /// - A key the replacement removed for an old row it did not take is put back. If a row was added for the key
  ///   meanwhile, the two rows are compared as if that row had been added with the old row in the map.
  ///
  /// The undo is only done when the new segment holds the same data as the old segment, as when a consuming segment
  /// is committed, or a segment is reloaded or compacted: the new segment moved each key it took at an equal
  /// comparison value, from the old segment only, and added no key. No row of another segment then lost to the new
  /// segment, and the new segment did not raise the largest seen comparison value. The undo is not done when:
  ///
  /// - the new segment has other data, e.g. when a refresh downloaded it. A refresh may also have replaced the old
  ///   segment's directory, so that the old segment's bitmap no longer matches the files there.
  /// - the table is inconsistent during consumption, as its previous record locations are not logged.
  ///
  /// The changes then stay as they are.
  @Override
  protected boolean undoFailedReplaceSegment(ImmutableSegment segment, IndexSegment oldSegment) {
    ReplaceUndoLog undoLog = _replaceUndoLogs.get(oldSegment);
    ThreadSafeMutableRoaringBitmap oldValidDocIds = oldSegment.getValidDocIds();
    ThreadSafeMutableRoaringBitmap validDocIds = segment.getValidDocIds();
    if (undoLog == null || undoLog._notUndoable || oldValidDocIds == null || validDocIds == null
        || _context.isTableTypeInconsistentDuringConsumption() || (oldSegment instanceof ImmutableSegment
        && oldSegment.getSegmentMetadata().getCrc() != segment.getSegmentMetadata().getCrc())) {
      return false;
    }
    ThreadSafeMutableRoaringBitmap oldQueryableDocIds = oldSegment.getQueryableDocIds();
    try (UpsertUtils.RecordInfoReader recordInfoReader = new UpsertUtils.RecordInfoReader(oldSegment,
        _primaryKeyColumns, _comparisonColumns, _deleteRecordColumn)) {
      // Keys moved to the new segment
      for (Int2IntMap.Entry entry : undoLog._movedDocIds.int2IntEntrySet()) {
        int newDocId = entry.getIntKey();
        int docId = entry.getIntValue();
        RecordInfo recordInfo = recordInfoReader.getRecordInfo(docId);
        _primaryKeyToRecordLocationMap.compute(HashUtils.hashPrimaryKey(recordInfo.getPrimaryKey(), _hashFunction),
            (primaryKey, recordLocation) -> {
              if (recordLocation == null) {
                if (validDocIds.contains(newDocId)) {
                  // The metadata TTL removed the key at the new segment, keeping the row valid
                  addDocId(oldSegment, oldValidDocIds, oldQueryableDocIds, docId, recordInfo);
                } else if (oldValidDocIds.contains(docId)) {
                  removeDocId(oldSegment, docId);
                }
                return null;
              }
              if (recordLocation.getSegment() == segment) {
                replaceDocId(oldSegment, oldValidDocIds, oldQueryableDocIds, segment, recordLocation.getDocId(), docId,
                    recordInfo);
                return new RecordLocation(oldSegment, docId, recordInfo.getComparisonValue());
              }
              // The key moved on to a newer row. Under consistency mode NONE, the replacement did not invalidate the
              // old row.
              if (oldValidDocIds.contains(docId)) {
                removeDocId(oldSegment, docId);
              }
              return recordLocation;
            });
      }
      // Keys the replacement removed for the old rows it did not take. Their rows are still valid.
      PeekableIntIterator docIdIterator = undoLog._removedDocIds.getIntIterator();
      while (docIdIterator.hasNext()) {
        int docId = docIdIterator.next();
        RecordInfo recordInfo = recordInfoReader.getRecordInfo(docId);
        Comparable comparisonValue = recordInfo.getComparisonValue();
        _primaryKeyToRecordLocationMap.compute(HashUtils.hashPrimaryKey(recordInfo.getPrimaryKey(), _hashFunction),
            (primaryKey, recordLocation) -> {
              if (recordLocation == null) {
                return new RecordLocation(oldSegment, docId, comparisonValue);
              }
              // A row added for the key meanwhile was accepted as new. It keeps the key if it would also have won
              // against the old row: a consuming row wins ties, and other rows win them as segment adds decide.
              IndexSegment currentSegment = recordLocation.getSegment();
              int comparisonResult = comparisonValue.compareTo(recordLocation.getComparisonValue());
              if (comparisonResult > 0 || (comparisonResult == 0 && !(currentSegment instanceof MutableSegment)
                  && !shouldReplaceOnComparisonTie(currentSegment.getSegmentName(), oldSegment.getSegmentName(),
                  getAuthoritativeUpdateOrCreationTime(currentSegment),
                  getAuthoritativeUpdateOrCreationTime(oldSegment)))) {
                replaceDocId(oldSegment, oldValidDocIds, oldQueryableDocIds, currentSegment, recordLocation.getDocId(),
                    docId, recordInfo);
                return new RecordLocation(oldSegment, docId, comparisonValue);
              }
              removeDocId(oldSegment, docId);
              return recordLocation;
            });
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    // The old segment's bitmap changed again since it was last marked
    trackUpdatedSegmentsSinceLastSnapshot(oldSegment);
    return true;
  }

  @Override
  public void doRemoveExpiredPrimaryKeys() {
    AtomicInteger numMetadataTTLKeysRemoved = new AtomicInteger();
    AtomicInteger numDeletedTTLKeysRemoved = new AtomicInteger();
    AtomicInteger numTotalKeysMarkForDeletion = new AtomicInteger();
    AtomicInteger numDeletedKeysWithinTTLWindow = new AtomicInteger();
    double largestSeenComparisonValue = _largestSeenComparisonValue.get();
    double metadataTTLKeysThreshold =
        _metadataTTL > 0 ? largestSeenComparisonValue - _metadataTTL : Double.NEGATIVE_INFINITY;
    double deletedKeysThreshold =
        _deletedKeysTTL > 0 ? largestSeenComparisonValue - _deletedKeysTTL : Double.NEGATIVE_INFINITY;
    _primaryKeyToRecordLocationMap.forEach((primaryKey, recordLocation) -> {
      double comparisonValue = ((Number) recordLocation.getComparisonValue()).doubleValue();
      if (_metadataTTL > 0 && comparisonValue < metadataTTLKeysThreshold) {
        _primaryKeyToRecordLocationMap.remove(primaryKey, recordLocation);
        numMetadataTTLKeysRemoved.getAndIncrement();
      } else if (_deletedKeysTTL > 0) {
        ThreadSafeMutableRoaringBitmap currentQueryableDocIds = recordLocation.getSegment().getQueryableDocIds();
        // if key not part of queryable doc id, it means it is deleted
        if (currentQueryableDocIds != null && !currentQueryableDocIds.contains(recordLocation.getDocId())) {
          numTotalKeysMarkForDeletion.getAndIncrement();
          if (comparisonValue >= deletedKeysThreshold) {
            // If key is within the TTL window, do not remove it from the primary hashmap
            numDeletedKeysWithinTTLWindow.getAndIncrement();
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
    int numMetadataTTLKeys = numMetadataTTLKeysRemoved.get();
    if (numMetadataTTLKeys > 0) {
      _logger.info("Deleted {} primary keys based on metadataTTL", numMetadataTTLKeys);
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.METADATA_TTL_PRIMARY_KEYS_REMOVED,
          numMetadataTTLKeys);
    }
    int numDeletedTTLKeys = numDeletedTTLKeysRemoved.get();
    if (numDeletedTTLKeys > 0) {
      _logger.info("Deleted {} primary keys based on deletedKeysTTL", numDeletedTTLKeys);
      _serverMetrics.addMeteredTableValue(_tableNameWithType, ServerMeter.DELETED_KEYS_TTL_PRIMARY_KEYS_REMOVED,
          numDeletedTTLKeys);
    }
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
              RecordLocation newRecordLocation = new RecordLocation(segment, newDocId, newComparisonValue);
              if (segment == currentSegment) {
                replaceDocId(segment, validDocIds, queryableDocIds, currentDocId, newDocId, recordInfo);
              } else {
                // For consistent ParallelSegmentConsumptionPolicy like DISALLOW_ALWAYS and ALLOW_DURING_BUILD_ONLY,
                // we shouldn't be seeing two mutable segments, so ideally current segment shouldn't point to
                // Mutable segment, unless other modes are enabled which could lead to inconsistent behaviour
                if (_context.isTableTypeInconsistentDuringConsumption()
                    && !(currentSegment instanceof MutableSegment)) {
                  _previousKeyToRecordLocationMap.put(primaryKey, currentRecordLocation);
                }
                replaceDocId(segment, validDocIds, queryableDocIds, currentSegment, currentDocId, newDocId, recordInfo);
              }
              return newRecordLocation;
            } else {
              // Out-of-order record
              handleOutOfOrderEvent(currentRecordLocation.getComparisonValue(), recordInfo.getComparisonValue());
              isOutOfOrderRecord.set(true);
              return currentRecordLocation;
            }
          } else {
            // New primary key
            addDocId(segment, validDocIds, queryableDocIds, newDocId, recordInfo);
            return new RecordLocation(segment, newDocId, newComparisonValue);
          }
        });
    // Bump after the record is installed to avoid racing removeExpiredPrimaryKeys.
    if (isTTLEnabled()) {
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

  @VisibleForTesting
  static class RecordLocation {
    private final IndexSegment _segment;
    private final int _docId;
    private final Comparable _comparisonValue;

    public RecordLocation(IndexSegment indexSegment, int docId, Comparable comparisonValue) {
      _segment = indexSegment;
      _docId = docId;
      _comparisonValue = comparisonValue;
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
  }

  /// What a replacement changed, to undo it when it fails. Written by the replacing thread only.
  private static class ReplaceUndoLog {
    // Docs of the old segment whose keys moved to the new segment, by the key's newest doc in the new segment
    final Int2IntOpenHashMap _movedDocIds = new Int2IntOpenHashMap();
    // Docs of the old segment whose keys the replacement removed, as the new segment did not take them
    final MutableRoaringBitmap _removedDocIds = new MutableRoaringBitmap();
    // Whether the new segment took a key at a newer comparison value, took one from another segment, or added one
    boolean _notUndoable;

    ReplaceUndoLog() {
      _movedDocIds.defaultReturnValue(-1);
    }
  }
}
