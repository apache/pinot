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
package org.apache.pinot.segment.local.indexsegment.immutable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import it.unimi.dsi.fastutil.objects.Object2ObjectOpenHashMap;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.dedup.PartitionDedupMetadataManager;
import org.apache.pinot.segment.local.indexsegment.IndexSegmentUtils;
import org.apache.pinot.segment.local.segment.index.datasource.ImmutableDataSource;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.index.map.ImmutableMapDataSource;
import org.apache.pinot.segment.local.segment.index.openstruct.ImmutableOpenStructDataSource;
import org.apache.pinot.segment.local.segment.index.readers.text.MultiColumnLuceneTextIndexReader;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentColumnReader;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.local.segment.virtualcolumn.VirtualColumnContext;
import org.apache.pinot.segment.local.startree.v2.store.StarTreeIndexContainer;
import org.apache.pinot.segment.local.upsert.DocIdsSnapshot;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.UpsertUtils;
import org.apache.pinot.segment.local.upsert.UpsertViewManager;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.FetchContext;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.IndexReader;
import org.apache.pinot.segment.spi.index.IndexType;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.column.ColumnIndexContainer;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.InvertedIndexReader;
import org.apache.pinot.segment.spi.index.reader.TextIndexReader;
import org.apache.pinot.segment.spi.index.startree.StarTreeV2;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.OpenStructNaming;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class ImmutableSegmentImpl implements ImmutableSegment {
  private static final Logger LOGGER = LoggerFactory.getLogger(ImmutableSegmentImpl.class);

  private final SegmentDirectory _segmentDirectory;
  private final SegmentMetadataImpl _segmentMetadata;
  private final Map<String, ColumnIndexContainer> _indexContainerMap;
  private final StarTreeIndexContainer _starTreeIndexContainer;
  private final TextIndexReader _multiColumnTextIndex;
  private final Map<String, DataSource> _dataSources;
  // Guards the post-registration hook so it reaches the directory at most once per segment instance, even when the
  // same segment is registered more than once (e.g. an upsert replacement with a consistency mode other than NONE
  // registers the new segment through a DuoSegmentDataManager and then directly).
  private final AtomicBoolean _segmentAdded = new AtomicBoolean();

  // Dedupe
  private PartitionDedupMetadataManager _partitionDedupMetadataManager;

  // For upsert
  private PartitionUpsertMetadataManager _partitionUpsertMetadataManager;
  private ThreadSafeMutableRoaringBitmap _validDocIds;
  private ThreadSafeMutableRoaringBitmap _queryableDocIds;
  private volatile boolean _hasDeletedDocIds;
  // Readers hold the read lock while reading columns through a cached reference; destroy() takes the write lock to
  // set _destroyed before closing the indexes
  private final ReentrantReadWriteLock _destroyLock = new ReentrantReadWriteLock();
  // Monotonic: destroy() is the only writer and never clears it
  private volatile boolean _destroyed;

  public ImmutableSegmentImpl(
      SegmentDirectory segmentDirectory,
      SegmentMetadataImpl segmentMetadata,
      Map<String, ColumnIndexContainer> columnIndexContainerMap,
      @Nullable StarTreeIndexContainer starTreeIndexContainer,
      @Nullable MultiColumnLuceneTextIndexReader multiColumnTextIndex) {
    _segmentDirectory = segmentDirectory;
    _segmentMetadata = segmentMetadata;
    _indexContainerMap = columnIndexContainerMap;
    _starTreeIndexContainer = starTreeIndexContainer;
    _dataSources = new Object2ObjectOpenHashMap<>(columnIndexContainerMap.size());

    Map<String, Map<String, DataSource>> openStructDenseChildren = new HashMap<>();
    Map<String, DataSource> openStructSparseChildren = new HashMap<>();
    Set<String> openStructParents = new HashSet<>();

    for (Map.Entry<String, ColumnIndexContainer> entry : columnIndexContainerMap.entrySet()) {
      String colName = entry.getKey();
      ColumnMetadata columnMetadata = Objects.requireNonNull(segmentMetadata.getColumnMetadataFor(colName),
          "Missing metadata for column: " + colName);

      if (columnMetadata.isMaterializedChild()) {
        String parent = columnMetadata.getParentColumn();
        openStructParents.add(parent);
        DataSource childDs = new ImmutableDataSource(columnMetadata, _indexContainerMap.get(colName));
        if (OpenStructNaming.isSparseColumn(colName)) {
          openStructSparseChildren.put(parent, childDs);
        } else {
          openStructDenseChildren.computeIfAbsent(parent, k -> new HashMap<>())
              .put(OpenStructNaming.parseKey(colName), childDs);
        }
        continue;
      }

      if (columnMetadata.getFieldSpec().getDataType() == FieldSpec.DataType.MAP) {
        _dataSources.put(colName, new ImmutableMapDataSource(columnMetadata, _indexContainerMap.get(colName)));
      } else {
        _dataSources.put(colName, new ImmutableDataSource(columnMetadata, _indexContainerMap.get(colName)));
      }
    }

    if (!openStructParents.isEmpty()) {
      Schema schema = segmentMetadata.getSchema();
      for (String parent : openStructParents) {
        FieldSpec fieldSpec = schema != null ? schema.getFieldSpecFor(parent) : null;
        if (schema == null) {
          LOGGER.warn("Segment '{}': skipping OPEN_STRUCT parent column '{}': no schema available. "
              + "Dense/sparse child data on disk will not be queryable.", segmentMetadata.getName(), parent);
          continue;
        }
        if (!(fieldSpec instanceof ComplexFieldSpec)) {
          LOGGER.warn("Segment '{}': skipping OPEN_STRUCT parent column '{}': fieldSpec is {} "
                  + "(expected ComplexFieldSpec). Dense/sparse child data on disk will not be queryable.",
              segmentMetadata.getName(), parent, fieldSpec != null ? fieldSpec.getClass().getSimpleName() : "null");
          continue;
        }
        ColumnMetadata parentMetadata = segmentMetadata.getColumnMetadataFor(parent);
        List<String> sparseKeys = null;
        Map<String, Integer> sparseMultiValueKeys = null;
        Map<String, DataType> sparseKeyTypes = null;
        if (parentMetadata != null) {
          sparseKeys = parentMetadata.getSparseKeys();
          sparseMultiValueKeys = parentMetadata.getSparseMultiValueKeys();
          sparseKeyTypes = parentMetadata.getSparseKeyTypes();
        }
        _dataSources.put(parent, new ImmutableOpenStructDataSource((ComplexFieldSpec) fieldSpec,
            openStructDenseChildren.getOrDefault(parent, Map.of()),
            openStructSparseChildren.get(parent), segmentMetadata.getTotalDocs(), sparseKeys,
            sparseMultiValueKeys, sparseKeyTypes));
      }
    }

    _multiColumnTextIndex = multiColumnTextIndex;
  }

  public ImmutableSegmentImpl(
      SegmentDirectory segmentDirectory,
      SegmentMetadataImpl segmentMetadata,
      Map<String, ColumnIndexContainer> columnIndexContainerMap,
      @Nullable StarTreeIndexContainer starTreeIndexContainer) {
    this(segmentDirectory, segmentMetadata, columnIndexContainerMap, starTreeIndexContainer, null);
  }

  public void enableDedup(PartitionDedupMetadataManager partitionDedupMetadataManager) {
    _partitionDedupMetadataManager = partitionDedupMetadataManager;
  }

  /// Enables upsert for this segment. It should be called before the segment getting queried.
  public void enableUpsert(PartitionUpsertMetadataManager partitionUpsertMetadataManager,
      ThreadSafeMutableRoaringBitmap validDocIds, @Nullable ThreadSafeMutableRoaringBitmap queryableDocIds) {
    _partitionUpsertMetadataManager = partitionUpsertMetadataManager;
    _validDocIds = validDocIds;
    _queryableDocIds = queryableDocIds;
  }

  @Nullable
  public MutableRoaringBitmap loadDocIdsFromSnapshot(String fileName) {
    DocIdsSnapshot snapshot = loadDocIdsSnapshot(fileName);
    return snapshot != null ? snapshot.docIds() : null;
  }

  @Nullable
  public DocIdsSnapshot loadDocIdsSnapshot(String fileName) {
    File docIdsSnapshotFile = getSnapshotFile(fileName);
    if (docIdsSnapshotFile.exists()) {
      try {
        byte[] bytes = FileUtils.readFileToByteArray(docIdsSnapshotFile);
        DocIdsSnapshot snapshot = DocIdsSnapshot.fromBytes(bytes);
        LOGGER.info("Loaded docIds from snapshot for segment: {} with: {} docs", getSegmentName(),
            snapshot.docIds().getCardinality());
        return snapshot;
      } catch (Exception e) {
        LOGGER.warn("Caught exception while loading docIds from snapshot file: {}, ignoring the snapshot",
            docIdsSnapshotFile);
      }
    }
    return null;
  }

  /// Persists the doc ids bitmap snapshot into the given file, followed by its diagnostics when given.
  public void persistDocIdsSnapshot(String fileName, ThreadSafeMutableRoaringBitmap.CardinalityAndBytes docIdsSnapshot,
      @Nullable DocIdsSnapshot.Metadata metadata)
      throws IOException {
    persistDocIdsSnapshot(fileName, docIdsSnapshot, metadata, false);
  }

  /// Persists the doc ids bitmap snapshot into the given file, followed by its diagnostics when given. With `sync` set,
  /// the snapshot is made durable before it replaces the previous one, and the replacement is made durable after.
  /// @throws IOException if the snapshot cannot be written or synced, in which case the previous one is kept
  public void persistDocIdsSnapshot(String fileName, ThreadSafeMutableRoaringBitmap.CardinalityAndBytes docIdsSnapshot,
      @Nullable DocIdsSnapshot.Metadata metadata, boolean sync)
      throws IOException {
    File tmpFile =
        new File(SegmentDirectoryPaths.findSegmentDirectory(_segmentMetadata.getIndexDir()), fileName + "_tmp");
    if (tmpFile.exists()) {
      LOGGER.warn("Previous snapshot was not taken cleanly. Remove tmp file: {}", tmpFile);
      FileUtils.deleteQuietly(tmpFile);
    }
    try (FileOutputStream fos = new FileOutputStream(tmpFile)) {
      DocIdsSnapshot.write(fos, docIdsSnapshot.getBytes(), metadata);
    }
    if (sync) {
      org.apache.pinot.common.utils.FileUtils.syncFile(tmpFile);
    }
    File docIdsSnapshotFile = getSnapshotFile(fileName);
    Preconditions.checkState(tmpFile.renameTo(docIdsSnapshotFile),
        "Failed to rename tmp snapshot file: %s to snapshot file: %s", tmpFile, docIdsSnapshotFile);
    if (sync) {
      org.apache.pinot.common.utils.FileUtils.syncDirectory(docIdsSnapshotFile.getParentFile());
    }
    LOGGER.info("Persisted {} with: {} docs for segment: {}", fileName, docIdsSnapshot.getCardinality(),
        getSegmentName());
  }

  public void deleteSnapshotFile(String fileName) {
    File snapshotFile = getSnapshotFile(fileName);
    if (snapshotFile.exists()) {
      try {
        if (!FileUtils.deleteQuietly(snapshotFile)) {
          LOGGER.warn("Cannot delete old snapshot file: {}, skipping", snapshotFile);
          return;
        }
        LOGGER.info("Deleted {} for segment: {}", fileName, getSegmentName());
      } catch (Exception e) {
        LOGGER.warn("Caught exception while deleting snapshot file: {}, skipping", snapshotFile);
      }
    }
  }

  private File getSnapshotFile(String fileName) {
    return new File(SegmentDirectoryPaths.findSegmentDirectory(getSegmentMetadata().getIndexDir()), fileName);
  }

  public boolean hasSnapshotFile(String fileName) {
    return getSnapshotFile(fileName).exists();
  }

  /// if re processing or reload is needed on a segment then return true
  public boolean isReloadNeeded(IndexLoadingConfig indexLoadingConfig)
      throws Exception {
    return ImmutableSegmentLoader.needPreprocess(_segmentDirectory, indexLoadingConfig);
  }

  @Override
  public <I extends IndexReader> I getIndex(String column, IndexType<?, I, ?> type) {
    ColumnIndexContainer container = _indexContainerMap.get(column);
    if (container == null) {
      throw new NullPointerException("Invalid column: " + column);
    }
    return type.getIndexReader(container);
  }

  @Override
  public Dictionary getDictionary(String column) {
    return getIndex(column, StandardIndexes.dictionary());
  }

  @Override
  public ForwardIndexReader getForwardIndex(String column) {
    return getIndex(column, StandardIndexes.forward());
  }

  @Override
  public InvertedIndexReader getInvertedIndex(String column) {
    return getIndex(column, StandardIndexes.inverted());
  }

  @Override
  public long getSegmentSizeBytes() {
    return _segmentDirectory.getDiskSizeBytes();
  }

  @Nullable
  @Override
  public String getTier() {
    return _segmentDirectory.getTier();
  }

  /// Copies this segment's files into `dest` through its [SegmentDirectory], the same way a reload copies a segment
  /// out of its current storage before reprocessing it. Unlike copying [SegmentMetadataImpl#getIndexDir()], this does
  /// not assume the segment's files are in a local directory: it works with any [SegmentDirectory] that implements
  /// [SegmentDirectory#copyTo(File)].
  ///
  /// The segment itself is not modified. [#destroy()] waits for the copy to finish. The caller must hold the segment's
  /// lock from its table data manager (`TableDataManager.getSegmentLock(segmentName)`) for the whole copy, so that its
  /// files are not changed or deleted while they are read: reloading, replacing or deleting the segment, and writing
  /// its upsert doc ids snapshots, all change its files under this lock. Prefer `TableDataManager.copySegment()`, which
  /// takes the lock and a reference to the segment.
  ///
  /// @param dest the destination directory, which must not exist yet. It is deleted if the copy fails.
  /// @throws IllegalStateException if the segment is destroyed, or if the copy did not produce this segment in `dest`
  ///   (e.g. the segment's files are gone, its [SegmentDirectory] does not support copying, or the copied files belong
  ///   to another version of the segment)
  public void copyTo(File dest)
      throws Exception {
    Preconditions.checkArgument(!dest.exists(), "Destination: %s already exists", dest);
    // Hold the read lock so that destroy() cannot close the segment directory during the copy
    Preconditions.checkState(tryAcquireReadLock(), "Cannot copy destroyed segment: %s", getSegmentName());
    try {
      _segmentDirectory.copyTo(dest);
      // SegmentDirectory.copyTo() returns without copying anything when it cannot find the segment's files, or when
      // the implementation does not support copying, so check that this segment was actually copied.
      Preconditions.checkState(dest.isDirectory() && SegmentDirectoryPaths.findMetadataFile(dest) != null,
          "Copying segment: %s did not produce a segment in: %s", getSegmentName(), dest);
      long copiedCrc = new SegmentMetadataImpl(dest).getCrc();
      Preconditions.checkState(copiedCrc == _segmentMetadata.getCrc(),
          "Copied segment: %s in: %s has CRC: %s, expected: %s", getSegmentName(), dest, copiedCrc,
          _segmentMetadata.getCrc());
    } catch (Exception e) {
      FileUtils.deleteQuietly(dest);
      throw e;
    } finally {
      releaseReadLock();
    }
  }

  @Override
  public String getSegmentName() {
    return _segmentMetadata.getName();
  }

  @Override
  public SegmentMetadataImpl getSegmentMetadata() {
    return _segmentMetadata;
  }

  @Override
  public DataSource getDataSource(String column, Schema schema) {
    DataSource dataSource = getDataSourceNullable(column);
    if (dataSource != null) {
      return dataSource;
    }
    FieldSpec fieldSpec = schema.getFieldSpecFor(column);
    Preconditions.checkState(fieldSpec != null, "Failed to find column: %s in schema: %s", column,
        schema.getSchemaName());
    return IndexSegmentUtils.createVirtualDataSource(
        new VirtualColumnContext(fieldSpec, _segmentMetadata.getTotalDocs(), _segmentMetadata));
  }

  @Override
  public Set<String> getColumnNames() {
    return _segmentMetadata.getAllColumns();
  }

  @Override
  public Set<String> getPhysicalColumnNames() {
    return _segmentMetadata.getPhysicalColumnNames();
  }

  @Override
  public boolean requiresFetch() {
    return _segmentDirectory.requiresFetch();
  }

  @Override
  public void prefetch(FetchContext fetchContext) {
    _segmentDirectory.prefetch(fetchContext);
  }

  @Override
  public void acquire(FetchContext fetchContext) {
    _segmentDirectory.acquire(fetchContext);
  }

  @Override
  public void release(FetchContext fetchContext) {
    _segmentDirectory.release(fetchContext);
  }

  @Override
  public void onSegmentAdded() {
    if (!_segmentAdded.compareAndSet(false, true)) {
      // Already notified for this segment instance; a repeated registration must not notify the directory again.
      return;
    }
    // Best-effort: this fires after the segment is already serving, so a failure cannot roll back the registration.
    try {
      _segmentDirectory.onSegmentAdded();
    } catch (Exception e) {
      LOGGER.warn("Caught exception in onSegmentAdded for segment: {}. Continuing with error.", getSegmentName(), e);
    }
  }

  @Override
  public void offload() {
    if (_partitionUpsertMetadataManager != null) {
      _partitionUpsertMetadataManager.removeSegment(this);
    }
    if (_partitionDedupMetadataManager != null) {
      _partitionDedupMetadataManager.removeSegment(this);
    }
  }

  @Override
  public void destroy() {
    String segmentName = getSegmentName();
    LOGGER.info("Trying to destroy segment : {}", segmentName);
    if (_partitionUpsertMetadataManager != null) {
      _partitionUpsertMetadataManager.untrackSegmentForUpsertView(this);
    }
    // Wait for in-flight column reads (see tryAcquireReadLock) and make later ones skip this segment
    _destroyLock.writeLock().lock();
    try {
      _destroyed = true;
    } finally {
      _destroyLock.writeLock().unlock();
    }
    // StarTreeIndexContainer refers to other column index containers, so close it firstly.
    if (_starTreeIndexContainer != null) {
      try {
        _starTreeIndexContainer.close();
      } catch (IOException e) {
        LOGGER.error("Failed to close star-tree. Continuing with error.", e);
      }
    }
    if (_multiColumnTextIndex != null) {
      try {
        _multiColumnTextIndex.close();
      } catch (Exception e) {
        LOGGER.error("Failed to close multi-column index for segment " + segmentName + ". Continuing with error.", e);
      }
    }

    for (Map.Entry<String, ColumnIndexContainer> entry : _indexContainerMap.entrySet()) {
      try {
        entry.getValue().close();
      } catch (IOException e) {
        LOGGER.error("Failed to close indexes for column: {}. Continuing with error.", entry.getKey(), e);
      }
    }
    try {
      _segmentDirectory.close();
    } catch (Exception e) {
      LOGGER.error("Failed to close segment directory: {}. Continuing with error.", _segmentDirectory, e);
    }
  }

  /// True once [#destroy()] has set the flag: the index buffers may be closed and must not be read.
  @VisibleForTesting
  boolean isDestroyed() {
    return _destroyed;
  }

  /// Blocks [#destroy()] while the caller reads this segment's columns through a cached reference. Returns false,
  /// without holding the lock, once the segment is destroyed. A true return must be paired with [#releaseReadLock()].
  public boolean tryAcquireReadLock() {
    // Fast path: the flag is monotonic, so a true reading is definitive. A false one is re-checked under the lock.
    if (_destroyed) {
      return false;
    }
    _destroyLock.readLock().lock();
    if (_destroyed) {
      _destroyLock.readLock().unlock();
      return false;
    }
    return true;
  }

  public void releaseReadLock() {
    _destroyLock.readLock().unlock();
  }

  @Nullable
  @Override
  public DataSource getDataSourceNullable(String column) {
    return _dataSources.get(column);
  }

  @Nullable
  @Override
  public List<StarTreeV2> getStarTrees() {
    return _starTreeIndexContainer != null ? _starTreeIndexContainer.getStarTrees() : null;
  }

  @Nullable
  @Override
  public TextIndexReader getMultiColumnTextIndex() {
    return _multiColumnTextIndex;
  }

  @Nullable
  public PartitionUpsertMetadataManager getPartitionUpsertMetadataManager() {
    return _partitionUpsertMetadataManager;
  }

  @Nullable
  @Override
  public ThreadSafeMutableRoaringBitmap getValidDocIds() {
    return _validDocIds;
  }

  @Nullable
  @Override
  public ThreadSafeMutableRoaringBitmap getQueryableDocIds() {
    return _queryableDocIds;
  }

  @Override
  public boolean hasDeletedDocIds() {
    return _hasDeletedDocIds;
  }

  /// Marks that this segment has externally-supplied deleted docs -- excluded at query time but still counted in
  /// total docs -- so selection LIMIT pruning skips it.
  public void setHasDeletedDocIds(boolean hasDeletedDocIds) {
    _hasDeletedDocIds = hasDeletedDocIds;
  }

  @Override
  public boolean hasNoQueryableDocs() {
    if (_partitionUpsertMetadataManager == null) {
      return false;
    }
    UpsertViewManager viewManager = _partitionUpsertMetadataManager.getUpsertViewManager();
    if (viewManager != null) {
      MutableRoaringBitmap queryableDocIdsSnapshot = viewManager.getQueryableDocIdsSnapshot(this);
      if (queryableDocIdsSnapshot != null) {
        return queryableDocIdsSnapshot.isEmpty();
      }
      return false;
    }
    ThreadSafeMutableRoaringBitmap queryableDocIds = getQueryableDocIds();
    if (queryableDocIds != null) {
      return queryableDocIds.isEmpty();
    }
    ThreadSafeMutableRoaringBitmap validDocIds = getValidDocIds();
    return validDocIds != null && validDocIds.isEmpty();
  }

  @Override
  public boolean hasNoValidDocs() {
    return UpsertUtils.hasNoValidDocs(_partitionUpsertMetadataManager, this);
  }

  @Override
  public GenericRow getRecord(int docId, GenericRow reuse) {
    try (PinotSegmentRecordReader recordReader = new PinotSegmentRecordReader()) {
      recordReader.init(this);
      recordReader.getRecord(docId, reuse);
      return reuse;
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while reading record for docId: " + docId, e);
    }
  }

  @Override
  public Object getValue(int docId, String column) {
    try (PinotSegmentColumnReader columnReader = new PinotSegmentColumnReader(this, column)) {
      return columnReader.getValue(docId);
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Caught exception while reading value for docId: %d, column: %s", docId, column), e);
    }
  }
}
