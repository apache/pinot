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
package org.apache.pinot.core.data.manager.offline;

import com.google.common.cache.CacheBuilder;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.IdealState;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.segment.SegmentPartitionMetadata;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ServerGauge;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.core.data.manager.DuoSegmentDataManager;
import org.apache.pinot.segment.local.upsert.PartitionUpsertMetadataManager;
import org.apache.pinot.segment.local.upsert.UpsertContext;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.partition.metadata.ColumnPartitionMetadata;
import org.mockito.InOrder;
import org.slf4j.LoggerFactory;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;


/// Tests that [OfflineTableDataManager] takes the upsert snapshot and removes the expired primary keys of the partition
/// on the thread adding a segment, once every segment of the partition on the server is loaded.
public class OfflineTableDataManagerTest {
  private static final String TABLE_NAME_WITH_TYPE = "testTable_OFFLINE";
  private static final String SERVER = "server_0";

  // ONLINE segments of this server. "loaded" is registered and loaded.
  private IdealState _idealState;
  // Partitions in the segment ZK metadata. A segment not in it has no ZK metadata.
  private Map<String, Integer> _segmentPartitions;

  @BeforeMethod
  public void setUp() {
    _idealState = new IdealState(TABLE_NAME_WITH_TYPE);
    _idealState.setPartitionState("loaded", SERVER, "ONLINE");
    _segmentPartitions = new HashMap<>();
  }

  @DataProvider
  public static Object[][] ttls() {
    // metadataTTL, deletedKeysTTL, whether the snapshot is taken before removing the expired keys
    return new Object[][]{{30.0, 0.0, true}, {0.0, 30.0, false}, {30.0, 30.0, true}};
  }

  /// Same order as a REALTIME consuming segment: snapshot first with metadata TTL, removal first otherwise.
  @Test(dataProvider = "ttls")
  public void testOrder(double metadataTTL, double deletedKeysTTL, boolean snapshotFirst) {
    PartitionUpsertMetadataManager partitionManager = mockPartitionManager(metadataTTL);
    when(partitionManager.getContext().getDeletedKeysTTL()).thenReturn(deletedKeysTTL);
    new TestOfflineTableDataManager(() -> true).onUpsertSegmentAdded(0, partitionManager);
    InOrder inOrder = inOrder(partitionManager);
    if (snapshotFirst) {
      inOrder.verify(partitionManager).takeSnapshot();
      inOrder.verify(partitionManager).removeExpiredPrimaryKeys();
    } else {
      inOrder.verify(partitionManager).removeExpiredPrimaryKeys();
      inOrder.verify(partitionManager).takeSnapshot();
    }
  }

  /// Nothing runs while the server loads its segments at startup.
  @Test
  public void testNothingDuringStartup() {
    PartitionUpsertMetadataManager partitionManager = mockPartitionManager(30);
    AtomicBoolean serverReady = new AtomicBoolean();
    OfflineTableDataManager tableDataManager = new TestOfflineTableDataManager(serverReady::get);
    tableDataManager.onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager, never()).takeSnapshot();
    verify(partitionManager, never()).removeExpiredPrimaryKeys();

    serverReady.set(true);
    tableDataManager.onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager).takeSnapshot();
    verify(partitionManager).removeExpiredPrimaryKeys();
  }

  /// Without the server readiness check, only the loaded check is used, also at startup.
  @Test
  public void testWithoutServerReadinessCheck() {
    PartitionUpsertMetadataManager partitionManager = mockPartitionManager(30);
    OfflineTableDataManager tableDataManager = new TestOfflineTableDataManager();
    _idealState.setPartitionState("notLoaded", SERVER, "ONLINE");
    tableDataManager.onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager, never()).takeSnapshot();

    _idealState.getRecord().getMapFields().remove("notLoaded");
    tableDataManager.onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager).takeSnapshot();
    verify(partitionManager).removeExpiredPrimaryKeys();
  }

  @Test
  public void testNothingWhenSnapshotAndTtlAreDisabled() {
    PartitionUpsertMetadataManager partitionManager = mockPartitionManager(0);
    when(partitionManager.getContext().isSnapshotEnabled()).thenReturn(false);
    new TestOfflineTableDataManager(() -> true).onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager, never()).takeSnapshot();
    verify(partitionManager, never()).removeExpiredPrimaryKeys();
  }

  /// Only ONLINE segments of this server count. A segment not loaded blocks only its partition, and a segment with an
  /// unknown partition blocks all partitions.
  @Test
  public void testWaitsForSegmentsOfPartition() {
    PartitionUpsertMetadataManager partition0 = mockPartitionManager(30);
    PartitionUpsertMetadataManager partition1 = mockPartitionManager(30);
    OfflineTableDataManager tableDataManager = new TestOfflineTableDataManager(() -> true);
    _idealState.setPartitionState("offline", SERVER, "OFFLINE");
    _idealState.setPartitionState("otherServer", "server_1", "ONLINE");
    _idealState.setPartitionState("notLoadedOfPartition1", SERVER, "ONLINE");
    _segmentPartitions.put("notLoadedOfPartition1", 1);
    tableDataManager.onUpsertSegmentAdded(0, partition0);
    tableDataManager.onUpsertSegmentAdded(1, partition1);
    verify(partition0).takeSnapshot();
    verify(partition1, never()).takeSnapshot();

    _idealState.setPartitionState("unknownPartition", SERVER, "ONLINE");
    tableDataManager.onUpsertSegmentAdded(0, partition0);
    verify(partition0, times(1)).takeSnapshot();

    _idealState.getRecord().getMapFields().clear();
    tableDataManager.onUpsertSegmentAdded(0, partition0);
    verify(partition0, times(1)).takeSnapshot();
  }

  /// A registered segment counts as loaded only once its upsert metadata is initialized. Until then its add is still
  /// running or failed, or it is being replaced under the SYNC or SNAPSHOT consistency mode, and the snapshot or the
  /// removal could see its keys half added. Under the NONE mode, the old segment stays registered while it is
  /// replaced, so this check doesn't wait for it. A removal during that replace gives the same rows as one after it.
  /// A blocked partition shows in the [ServerGauge#UPSERT_PARTITION_BLOCKED] gauge.
  @Test
  public void testWaitsForSegmentBeingAdded() {
    PartitionUpsertMetadataManager partitionManager = mockPartitionManager(30);
    OfflineTableDataManager tableDataManager = new TestOfflineTableDataManager(() -> true);
    _idealState.setPartitionState("adding", SERVER, "ONLINE");
    _segmentPartitions.put("adding", 0);
    ImmutableSegmentDataManager adding = new ImmutableSegmentDataManager(mock(ImmutableSegment.class));
    tableDataManager.registerSegment("adding", adding);
    tableDataManager.onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager, never()).takeSnapshot();
    String blockedGauge = ServerGauge.UPSERT_PARTITION_BLOCKED.getGaugeName() + "." + TABLE_NAME_WITH_TYPE + ".0";
    assertEquals(ServerMetrics.get().getGaugeValue(blockedGauge), 1L);

    // A replacement in progress, under the SYNC and SNAPSHOT consistency modes
    ImmutableSegmentDataManager replacement = new ImmutableSegmentDataManager(mock(ImmutableSegment.class));
    replacement.markPartitionMetadataInitialized();
    tableDataManager.registerSegment("adding", new DuoSegmentDataManager(replacement, adding));
    tableDataManager.onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager, never()).takeSnapshot();

    tableDataManager.registerSegment("adding", replacement);
    tableDataManager.onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager).takeSnapshot();
    verify(partitionManager).removeExpiredPrimaryKeys();
    assertEquals(ServerMetrics.get().getGaugeValue(blockedGauge), 0L);
  }

  /// A failure doesn't fail the segment add.
  @Test
  public void testFailureDoesNotFailSegmentAdd() {
    PartitionUpsertMetadataManager partitionManager = mockPartitionManager(30);
    OfflineTableDataManager tableDataManager = new TestOfflineTableDataManager(() -> true);
    when(tableDataManager.getHelixManager().getHelixDataAccessor()).thenThrow(new IllegalStateException("test"));
    tableDataManager.onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager, never()).takeSnapshot();

    partitionManager = mockPartitionManager(30);
    doThrow(new RuntimeException("test")).when(partitionManager).takeSnapshot();
    new TestOfflineTableDataManager(() -> true).onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager).takeSnapshot();

    // Without metadata TTL, a failed removal skips the snapshot, so it doesn't save valid doc ids the removal didn't
    // finish
    partitionManager = mockPartitionManager(0);
    when(partitionManager.getContext().getDeletedKeysTTL()).thenReturn(30.0);
    doThrow(new RuntimeException("test")).when(partitionManager).removeExpiredPrimaryKeys();
    new TestOfflineTableDataManager(() -> true).onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager).removeExpiredPrimaryKeys();
    verify(partitionManager, never()).takeSnapshot();
  }

  /// Nothing runs once the table is shut down.
  @Test
  public void testNothingAfterShutdown() {
    PartitionUpsertMetadataManager partitionManager = mockPartitionManager(30);
    OfflineTableDataManager tableDataManager = new TestOfflineTableDataManager(() -> true) {
      {
        _shutDown = true;
      }
    };
    tableDataManager.onUpsertSegmentAdded(0, partitionManager);
    verify(partitionManager, never()).takeSnapshot();
    verify(partitionManager, never()).removeExpiredPrimaryKeys();
  }

  private static PartitionUpsertMetadataManager mockPartitionManager(double metadataTTL) {
    UpsertContext context = mock(UpsertContext.class);
    when(context.isSnapshotEnabled()).thenReturn(true);
    when(context.getMetadataTTL()).thenReturn(metadataTTL);
    PartitionUpsertMetadataManager partitionManager = mock(PartitionUpsertMetadataManager.class);
    when(partitionManager.getContext()).thenReturn(context);
    doCallRealMethod().when(partitionManager).takeSnapshotAndRemoveExpiredPrimaryKeys();
    doCallRealMethod().when(partitionManager).takeSnapshotAndRemoveExpiredPrimaryKeys(any(), any());
    return partitionManager;
  }

  /// Returns a Helix manager that reads [#_idealState] and [#_segmentPartitions].
  @SuppressWarnings("unchecked")
  private HelixManager mockHelixManager() {
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(new PropertyKey.Builder("testCluster"));
    when(dataAccessor.getProperty(any(PropertyKey.class))).thenAnswer(invocation -> _idealState);
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    when(propertyStore.get(anyString(), any(), anyInt())).thenAnswer(invocation -> {
      String path = invocation.getArgument(0);
      String segmentName = path.substring(path.lastIndexOf('/') + 1);
      Integer partition = _segmentPartitions.get(segmentName);
      if (partition == null) {
        return null;
      }
      SegmentZKMetadata zkMetadata = new SegmentZKMetadata(segmentName);
      zkMetadata.setPartitionMetadata(new SegmentPartitionMetadata(
          Map.of("pk", new ColumnPartitionMetadata("Modulo", 2, Set.of(partition), null))));
      return zkMetadata.toZNRecord();
    });
    HelixManager helixManager = mock(HelixManager.class);
    when(helixManager.getHelixDataAccessor()).thenReturn(dataAccessor);
    when(helixManager.getHelixPropertyStore()).thenReturn(propertyStore);
    when(helixManager.getInstanceName()).thenReturn(SERVER);
    return helixManager;
  }

  private class TestOfflineTableDataManager extends OfflineTableDataManager {
    TestOfflineTableDataManager() {
      init();
    }

    TestOfflineTableDataManager(BooleanSupplier serverReady) {
      super(serverReady);
      init();
    }

    private void init() {
      _tableNameWithType = TABLE_NAME_WITH_TYPE;
      _logger = LoggerFactory.getLogger(OfflineTableDataManagerTest.class);
      _helixManager = mockHelixManager();
      _recentlyDeletedSegments = CacheBuilder.newBuilder().build();
      ImmutableSegmentDataManager loaded = new ImmutableSegmentDataManager(mock(ImmutableSegment.class));
      loaded.markPartitionMetadataInitialized();
      _segmentDataManagerMap.put("loaded", loaded);
    }
  }
}
