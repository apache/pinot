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

import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import javax.annotation.Nullable;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.Schema;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Moves a key between segments while a snapshot pass walks the tracked segments, and checks that no key ends up valid
/// in two snapshot files. Each segment has a fixed hash code, so the walk visits them in that order, and the segment
/// with hash 2 runs the move when the walk checks it. The walk reads one segment ahead, so an unchanged segment with
/// hash 3 sits between the trigger and the segments the move adds or removes.
public class BasePartitionUpsertMetadataManagerSnapshotOrderTest {
  private static final String REALTIME_TABLE_NAME = "testTable_REALTIME";
  private static final int KEY_DOC_ID = 0;

  /// The key moves from seg_1, which has a snapshot file, to seg_7, which has none, after the walk passed seg_1.
  @Test
  public void testKeyMovedDuringTheWalkIsNotValidInTwoFiles() {
    TestManager manager = new TestManager();
    TestSegment seg1 = new TestSegment("seg_1", 1, new Dir(KEY_DOC_ID), KEY_DOC_ID);
    TestSegment trigger = new TestSegment("seg_2", 2, new Dir(), new int[0]);
    TestSegment spacer = new TestSegment("seg_3", 3, new Dir(), new int[0]);
    TestSegment seg7 = new TestSegment("seg_7", 5, new Dir(), new int[0]);
    manager.track(seg1);
    manager.track(trigger);
    manager.track(spacer);
    manager.clearMarks();
    AtomicBoolean moved = new AtomicBoolean();
    trigger._onHashCode = new FireOnCall(1, () -> {
      // What an add of seg_7 does: it takes the key from seg_1 and marks seg_1, then tracks seg_7
      seg1._validDocIds.remove(KEY_DOC_ID);
      manager.trackUpdatedSegmentsSinceLastSnapshot(seg1);
      seg7._validDocIds.add(KEY_DOC_ID);
      manager.track(seg7);
      moved.set(true);
    });

    manager.doTakeSnapshot();

    assertTrue(moved.get());
    assertFalse(seg1._dir.hasKey() && seg7._dir.hasKey(), "The key is valid in the files of seg_1 and seg_7");
  }

  @DataProvider
  public Object[][] replaces() {
    return new Object[][]{{1}, {2}};
  }

  /// The key already moved from seg_1 to seg_7, and seg_1 is marked. A replace of seg_1 then finishes while the walk
  /// runs, on the walk's first or second check of seg_2. The new copy goes where the walk has already been and the old
  /// copy leaves where it has not been yet, so a walk that does not wait for the replace sees neither copy.
  @Test(dataProvider = "replaces")
  public void testReplaceDuringTheWalkDoesNotHideTheSegment(int triggerCall)
      throws Exception {
    TestManager manager = new TestManager();
    Dir seg1Dir = new Dir(KEY_DOC_ID);
    TestSegment oldSeg1 = new TestSegment("seg_1", 4, seg1Dir, KEY_DOC_ID);
    TestSegment newSeg1 = new TestSegment("seg_1", 1, seg1Dir, new int[0]);
    TestSegment trigger = new TestSegment("seg_2", 2, new Dir(), new int[0]);
    TestSegment spacer = new TestSegment("seg_3", 3, new Dir(), new int[0]);
    TestSegment seg7 = new TestSegment("seg_7", 5, new Dir(), new int[0]);
    manager.track(oldSeg1);
    manager.track(trigger);
    manager.track(spacer);
    manager.clearMarks();
    oldSeg1._validDocIds.remove(KEY_DOC_ID);
    manager.trackUpdatedSegmentsSinceLastSnapshot(oldSeg1);
    seg7._validDocIds.add(KEY_DOC_ID);
    manager.track(seg7);

    AtomicBoolean replaced = new AtomicBoolean();
    Thread replaceThread = new Thread(() -> {
      manager.replaceSegment(newSeg1, oldSeg1);
      replaced.set(true);
    });
    trigger._onHashCode = new FireOnCall(triggerCall, () -> {
      replaceThread.start();
      waitUntilDoneOrBlockedOn(replaceThread, manager._trackedSegments);
    });

    manager.doTakeSnapshot();
    if (replaceThread.getState() != Thread.State.NEW) {
      replaceThread.join(10_000L);
      assertTrue(replaced.get());
    }

    assertFalse(seg1Dir.hasKey() && seg7._dir.hasKey(), "The key is valid in the files of seg_1 and seg_7");
  }

  /// Returns once the thread has finished, or waits for the monitor of the given object, which the walk may hold.
  private static void waitUntilDoneOrBlockedOn(Thread thread, Object monitor) {
    long deadlineMs = System.currentTimeMillis() + 10_000L;
    while (System.currentTimeMillis() < deadlineMs) {
      if (thread.getState() == Thread.State.TERMINATED) {
        return;
      }
      ThreadInfo threadInfo = ManagementFactory.getThreadMXBean().getThreadInfo(thread.getId());
      LockInfo lockInfo = threadInfo != null ? threadInfo.getLockInfo() : null;
      if (threadInfo != null && threadInfo.getThreadState() == Thread.State.BLOCKED && lockInfo != null
          && lockInfo.getIdentityHashCode() == System.identityHashCode(monitor)) {
        return;
      }
      Thread.onSpinWait();
    }
    throw new AssertionError("The replace neither finished nor waited for the walk");
  }

  /// Runs the action on the given call only, counting from 1
  private static class FireOnCall implements Runnable {
    final int _call;
    final Runnable _action;
    final AtomicInteger _numCalls = new AtomicInteger();

    FireOnCall(int call, Runnable action) {
      _call = call;
      _action = action;
    }

    @Override
    public void run() {
      if (_numCalls.incrementAndGet() == _call) {
        _action.run();
      }
    }
  }

  /// The segment directory both copies of a segment share, holding its validDocIds snapshot file
  private static class Dir {
    volatile MutableRoaringBitmap _file;

    Dir(int... docIds) {
      _file = docIds.length > 0 ? MutableRoaringBitmap.bitmapOf(docIds) : null;
    }

    boolean hasKey() {
      MutableRoaringBitmap file = _file;
      return file != null && file.contains(KEY_DOC_ID);
    }
  }

  private static class TestSegment extends ImmutableSegmentImpl {
    final int _hashCode;
    final Dir _dir;
    volatile ThreadSafeMutableRoaringBitmap _validDocIds = new ThreadSafeMutableRoaringBitmap();
    volatile Runnable _onHashCode;

    TestSegment(String name, int hashCode, Dir dir, int... validDocIds) {
      super(mock(SegmentDirectory.class), metadata(name), new HashMap<>(), null);
      _hashCode = hashCode;
      _dir = dir;
      for (int docId : validDocIds) {
        _validDocIds.add(docId);
      }
    }

    private static SegmentMetadataImpl metadata(String name) {
      SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
      when(metadata.getName()).thenReturn(name);
      when(metadata.getCrc()).thenReturn(1L);
      when(metadata.getTotalDocs()).thenReturn(1);
      when(metadata.getZkCreationTime()).thenReturn(1000L);
      when(metadata.getZkPushTime()).thenReturn(Long.MIN_VALUE);
      when(metadata.getColumnMetadataFor(anyString())).thenReturn(mock(ColumnMetadata.class));
      return metadata;
    }

    @Override
    public int hashCode() {
      Runnable onHashCode = _onHashCode;
      if (onHashCode != null) {
        onHashCode.run();
      }
      return _hashCode;
    }

    @Override
    public boolean equals(Object o) {
      return this == o;
    }

    @Override
    public ThreadSafeMutableRoaringBitmap getValidDocIds() {
      return _validDocIds;
    }

    @Nullable
    @Override
    public ThreadSafeMutableRoaringBitmap getQueryableDocIds() {
      return null;
    }

    @Override
    public boolean hasSnapshotFile(String fileName) {
      return _dir._file != null;
    }

    @Override
    public void persistDocIdsSnapshot(String fileName,
        ThreadSafeMutableRoaringBitmap.CardinalityAndBytes docIdsSnapshot, @Nullable DocIdsSnapshot.Metadata metadata) {
      _dir._file = _validDocIds.getMutableRoaringBitmap();
    }
  }

  private static class TestManager extends ConcurrentMapPartitionUpsertMetadataManager {
    TestManager() {
      super(REALTIME_TABLE_NAME, 0, createContext());
    }

    private static UpsertContext createContext() {
      Map<String, Lock> segmentLocks = new ConcurrentHashMap<>();
      TableDataManager tableDataManager = mock(TableDataManager.class);
      when(tableDataManager.getSegmentLock(anyString())).thenAnswer(
          invocation -> segmentLocks.computeIfAbsent(invocation.getArgument(0), name -> new ReentrantLock()));
      return new UpsertContext.Builder().setTableConfig(mock(TableConfig.class)).setSchema(mock(Schema.class))
          .setTableDataManager(tableDataManager).setPrimaryKeyColumns(List.of("pk"))
          .setComparisonColumns(List.of("timeCol")).setEnableSnapshot(true).setUpsertViewRefreshIntervalMs(-1)
          .build();
    }

    void track(TestSegment segment) {
      _trackedSegments.add(segment);
      trackSegmentForSnapshot(segment);
    }

    void clearMarks() {
      _updatedSegmentsSinceLastSnapshot.clear();
    }

    /// What a replay does: it moves each valid key to the new copy and marks the old copy
    @Override
    protected void doReplaceSegment(ImmutableSegment segment, IndexSegment oldSegment) {
      ThreadSafeMutableRoaringBitmap oldValidDocIds = ((TestSegment) oldSegment)._validDocIds;
      for (int docId : oldValidDocIds.getMutableRoaringBitmap().toArray()) {
        ((TestSegment) segment)._validDocIds.add(docId);
        oldValidDocIds.remove(docId);
      }
      trackUpdatedSegmentsSinceLastSnapshot(oldSegment);
    }
  }
}
