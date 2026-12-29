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

import java.io.File;
import java.io.IOException;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentImpl;
import org.apache.pinot.segment.spi.MutableSegment;
import org.mockito.InOrder;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// Tests for [TableDataManager#copySegment(String, File)]: the segment lock and the segment reference must be held for
/// the whole copy, and both must be released whatever happens.
public class TableDataManagerCopySegmentTest {
  private static final String SEGMENT_NAME = "seg";
  private static final File DEST = new File("unused");

  private ReentrantLock _segmentLock;
  private TableDataManager _tableDataManager;
  private SegmentDataManager _segmentDataManager;
  private ImmutableSegmentImpl _segment;

  @BeforeMethod
  public void setUp()
      throws Exception {
    _segmentLock = new ReentrantLock();
    _tableDataManager = mock(TableDataManager.class);
    doCallRealMethod().when(_tableDataManager).copySegment(any(), any());
    when(_tableDataManager.getSegmentLock(SEGMENT_NAME)).thenReturn(_segmentLock);
    _segmentDataManager = mock(SegmentDataManager.class);
    _segment = mock(ImmutableSegmentImpl.class);
    when(_segmentDataManager.getSegment()).thenReturn(_segment);
    when(_tableDataManager.acquireSegment(SEGMENT_NAME)).thenReturn(_segmentDataManager);
  }

  @Test
  public void testCopiesUnderSegmentLockAndReference()
      throws Exception {
    doAnswer(invocation -> {
      assertTrue(_segmentLock.isHeldByCurrentThread());
      return null;
    }).when(_segment).copyTo(DEST);

    _tableDataManager.copySegment(SEGMENT_NAME, DEST);

    // The lock is taken before the segment is acquired, as in a reload, so the acquired segment owns the files
    InOrder inOrder = inOrder(_tableDataManager, _segment);
    inOrder.verify(_tableDataManager).getSegmentLock(SEGMENT_NAME);
    inOrder.verify(_tableDataManager).acquireSegment(SEGMENT_NAME);
    inOrder.verify(_segment).copyTo(DEST);
    inOrder.verify(_tableDataManager).releaseSegment(_segmentDataManager);
    assertFalse(_segmentLock.isLocked());
  }

  @Test
  public void testReleasesLockAndReferenceWhenCopyFails()
      throws Exception {
    doThrow(new IOException("boom")).when(_segment).copyTo(DEST);

    assertThrows(IOException.class, () -> _tableDataManager.copySegment(SEGMENT_NAME, DEST));

    verify(_tableDataManager).releaseSegment(_segmentDataManager);
    assertFalse(_segmentLock.isLocked());
  }

  @Test
  public void testRejectsSegmentThatIsNotLoaded()
      throws Exception {
    when(_tableDataManager.acquireSegment(SEGMENT_NAME)).thenReturn(null);

    assertThrows(IllegalStateException.class, () -> _tableDataManager.copySegment(SEGMENT_NAME, DEST));

    verify(_tableDataManager, never()).releaseSegment(any());
    assertFalse(_segmentLock.isLocked());
  }

  @Test
  public void testRejectsMutableSegment()
      throws Exception {
    when(_segmentDataManager.getSegment()).thenReturn(mock(MutableSegment.class));

    assertThrows(IllegalStateException.class, () -> _tableDataManager.copySegment(SEGMENT_NAME, DEST));

    verify(_tableDataManager).releaseSegment(_segmentDataManager);
    assertFalse(_segmentLock.isLocked());
  }
}
