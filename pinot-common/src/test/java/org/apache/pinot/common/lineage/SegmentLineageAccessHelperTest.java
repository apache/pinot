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
package org.apache.pinot.common.lineage;

import java.util.List;
import org.apache.helix.AccessOption;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.zkclient.exception.ZkBadVersionException;
import org.apache.helix.zookeeper.zkclient.exception.ZkNodeExistsException;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Tests that [SegmentLineageAccessHelper] creates a new lineage znode only if it does not exist, and keeps writing an
/// existing one with the expected version.
public class SegmentLineageAccessHelperTest {
  private static final String TABLE_NAME_WITH_TYPE = "testTable_OFFLINE";
  private static final String LINEAGE_PATH =
      ZKMetadataProvider.constructPropertyStorePathForSegmentLineage(TABLE_NAME_WITH_TYPE);

  private ZkHelixPropertyStore<ZNRecord> _propertyStore;
  private SegmentLineage _segmentLineage;

  @BeforeMethod
  @SuppressWarnings("unchecked")
  public void setUp() {
    _propertyStore = mock(ZkHelixPropertyStore.class);
    _segmentLineage = new SegmentLineage(TABLE_NAME_WITH_TYPE);
    _segmentLineage.addLineageEntry(SegmentLineageUtils.generateLineageEntryId(),
        new LineageEntry(List.of("s0"), List.of("s1"), LineageEntryState.IN_PROGRESS, 11111L));
  }

  @Test
  public void testCreateSegmentLineage() {
    when(_propertyStore.create(eq(LINEAGE_PATH), any(ZNRecord.class), eq(AccessOption.PERSISTENT))).thenReturn(true);

    assertTrue(SegmentLineageAccessHelper.createSegmentLineage(_propertyStore, _segmentLineage));

    verify(_propertyStore).create(LINEAGE_PATH, _segmentLineage.toZNRecord(), AccessOption.PERSISTENT);
    verify(_propertyStore, never()).set(any(), any(), anyInt(), anyInt());
  }

  @Test
  public void testCreateSegmentLineageWhenZnodeExists() {
    when(_propertyStore.create(eq(LINEAGE_PATH), any(ZNRecord.class), eq(AccessOption.PERSISTENT))).thenReturn(false);
    assertFalse(SegmentLineageAccessHelper.createSegmentLineage(_propertyStore, _segmentLineage));

    when(_propertyStore.create(eq(LINEAGE_PATH), any(ZNRecord.class), eq(AccessOption.PERSISTENT))).thenThrow(
        new ZkNodeExistsException("Node exists"));
    assertFalse(SegmentLineageAccessHelper.createSegmentLineage(_propertyStore, _segmentLineage));

    verify(_propertyStore, never()).set(any(), any(), anyInt(), anyInt());
  }

  @Test
  public void testWriteSegmentLineage() {
    when(_propertyStore.set(eq(LINEAGE_PATH), any(ZNRecord.class), eq(3), eq(AccessOption.PERSISTENT))).thenReturn(
        true);
    assertTrue(SegmentLineageAccessHelper.writeSegmentLineage(_propertyStore, _segmentLineage, 3));

    when(_propertyStore.set(eq(LINEAGE_PATH), any(ZNRecord.class), eq(4), eq(AccessOption.PERSISTENT))).thenThrow(
        new ZkBadVersionException("Bad version"));
    assertFalse(SegmentLineageAccessHelper.writeSegmentLineage(_propertyStore, _segmentLineage, 4));

    verify(_propertyStore, never()).create(any(), any(), anyInt());
  }
}
