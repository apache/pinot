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
package org.apache.pinot.server.starter.helix;

import com.google.common.cache.CacheBuilder;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.helix.AccessOption;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.utils.config.SchemaSerDeUtils;
import org.apache.pinot.common.utils.config.TableConfigSerDeUtils;
import org.apache.pinot.core.data.manager.provider.TableDataManagerProvider;
import org.apache.pinot.core.data.manager.realtime.SegmentBuildTimeLeaseExtender;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.zookeeper.data.Stat;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


/// Exercises table lifecycle ordering with controlled shutdown and segment callbacks, without starting a server.
public class HelixInstanceDataManagerLifecycleTest {
  private static final long TIMEOUT_SECONDS = 10;

  @DataProvider
  public Object[][] segmentTypes() {
    return new Object[][]{{false}, {true}};
  }

  @DataProvider
  public Object[][] tableManagerPresence() {
    return new Object[][]{{false}, {true}};
  }

  @Test(dataProvider = "tableManagerPresence")
  @SuppressWarnings("unchecked")
  public void testDeletedTableCreationChecksConfigTimestamp(boolean existingManager)
      throws Exception {
    String table = "deleted_REALTIME";
    ZNRecord configRecord = TableConfigSerDeUtils.toZNRecord(
        new TableConfigBuilder(TableType.REALTIME).setTableName("deleted").build());
    AtomicReference<ZNRecord> currentConfig = new AtomicReference<>(configRecord);
    AtomicLong creationTimeMs = new AtomicLong(100L);
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    when(propertyStore.get(eq(ZKMetadataProvider.constructPropertyStorePathForResourceConfig(table)), any(),
        eq(AccessOption.PERSISTENT))).thenAnswer(invocation -> {
          Stat stat = invocation.getArgument(1);
          if (stat != null) {
            stat.setCtime(creationTimeMs.get());
          }
          return currentConfig.get();
        });
    when(propertyStore.get(eq(ZKMetadataProvider.constructPropertyStorePathForSchema("deleted")), any(),
        eq(AccessOption.PERSISTENT))).thenReturn(
            SchemaSerDeUtils.toZNRecord(new Schema.SchemaBuilder().setSchemaName("deleted").build()));
    TableDataManager oldManager = mock(TableDataManager.class);
    TableDataManager replacement = mock(TableDataManager.class);
    TableDataManagerProvider provider = mock(TableDataManagerProvider.class);
    when(provider.getTableDataManager(any(), any(), any(), any(), any(), any(), any(), any(), any(), anyBoolean(),
        any()))
        .thenReturn(existingManager ? oldManager : replacement, replacement);
    HelixInstanceDataManager instance = new HelixInstanceDataManager();
    instance._recentlyDeletedTables = CacheBuilder.newBuilder().build();
    FieldUtils.writeField(instance, "_propertyStore", propertyStore, true);
    FieldUtils.writeField(instance, "_tableDataManagerProvider", provider, true);
    if (existingManager) {
      instance.addConsumingSegment(table, "old");
    }

    instance.deleteTable(table, 200L);
    instance.deleteTable(table, 200L);
    instance.deleteTable(table, 50L);
    assertThatThrownBy(() -> instance.addConsumingSegment(table, "stale"))
        .isInstanceOf(IllegalStateException.class);
    currentConfig.set(null);
    assertThatThrownBy(() -> instance.addConsumingSegment(table, "missing"))
        .isInstanceOf(IllegalStateException.class);
    assertThat(instance.getTableDataManager(table)).isNull();
    verify(provider, times(existingManager ? 1 : 0)).getTableDataManager(any(), any(), any(), any(), any(), any(),
        any(), any(), any(), anyBoolean(), any());

    // A genuinely recreated table is allowed, but a failed start must retain the deletion guard.
    currentConfig.set(configRecord);
    creationTimeMs.set(201L);
    doThrow(new IllegalStateException("start failure")).doNothing().when(replacement).start();
    assertThatThrownBy(() -> instance.addConsumingSegment(table, "failed"))
        .isInstanceOf(IllegalStateException.class);
    creationTimeMs.set(100L);
    assertThatThrownBy(() -> instance.addConsumingSegment(table, "stale-after-failure"))
        .isInstanceOf(IllegalStateException.class);
    assertThat(instance.getTableDataManager(table)).isNull();
    creationTimeMs.set(201L);
    instance.addConsumingSegment(table, "new");
    assertThat(instance.getTableDataManager(table)).isSameAs(replacement);
    assertThat(instance._recentlyDeletedTables.getIfPresent(table)).isNull();
    verify(replacement).addConsumingSegment("new");
  }

  @Test(dataProvider = "segmentTypes")
  public void testRecreationWaitsForOldLeaseShutdown(boolean consuming)
      throws Exception {
    String table = "lifecycle_" + consuming + "_REALTIME";
    TableDataManager oldManager = mock(TableDataManager.class);
    TableDataManager replacement = mock(TableDataManager.class);
    CountDownLatch shutdownEntered = new CountDownLatch(1);
    CountDownLatch finishShutdown = new CountDownLatch(1);
    CountDownLatch shutdownFinished = new CountDownLatch(1);
    AtomicInteger creations = new AtomicInteger();
    AtomicReference<SegmentBuildTimeLeaseExtender> replacementLease = new AtomicReference<>();
    SegmentBuildTimeLeaseExtender oldLease = SegmentBuildTimeLeaseExtender.getOrCreate("server", null, table);
    TestInstanceDataManager instance = new TestInstanceDataManager(name -> {
      if (creations.getAndIncrement() == 0) {
        return oldManager;
      }
      assertThat(shutdownFinished.getCount()).as("Replacement initialized before old lease shutdown completed")
          .isEqualTo(0);
      replacementLease.set(SegmentBuildTimeLeaseExtender.getOrCreate("server", null, name));
      return replacement;
    });
    doAnswer(invocation -> {
      shutdownEntered.countDown();
      await(finishShutdown);
      oldLease.shutDown();
      shutdownFinished.countDown();
      return null;
    }).when(oldManager).shutDown();
    addSegment(instance, table, "old", consuming);
    FutureTask<Void> deletion = new FutureTask<>(() -> {
      instance.deleteTable(table, 1L);
      return null;
    });
    Thread deletionThread = new Thread(deletion, "delete-table");
    FutureTask<Void> recreation = new FutureTask<>(() -> {
      addSegment(instance, table, "new", consuming);
      return null;
    });
    Thread recreationThread = new Thread(recreation, "recreate-table");
    try {
      deletionThread.start();
      await(shutdownEntered);
      recreationThread.start();
      // Wait for the competing operation to reach the lock, or expose an incorrectly completed creation.
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
      while (recreationThread.getState() != Thread.State.WAITING && !recreation.isDone()
          && System.nanoTime() < deadline) {
        Thread.sleep(10L);
      }
      assertThat(recreation).as("Recreation must wait for the old table's shutdown").isNotDone();
      assertThat(recreationThread.getState()).as("Recreation did not reach the lifecycle lock")
          .isEqualTo(Thread.State.WAITING);
      finishShutdown.countDown();
      deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      recreation.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      assertThat(replacementLease.get()).isNotSameAs(oldLease);
      assertThat(SegmentBuildTimeLeaseExtender.getLeaseExtender(table)).isSameAs(replacementLease.get());
      assertThat(instance.getTableDataManager(table)).isSameAs(replacement);
    } finally {
      finishShutdown.countDown();
      join(deletionThread);
      join(recreationThread);
      SegmentBuildTimeLeaseExtender lease = SegmentBuildTimeLeaseExtender.getLeaseExtender(table);
      if (lease != null) {
        lease.shutDown();
      }
    }
  }

  @Test
  public void testOtherTableCanInitializeDuringShutdown()
      throws Exception {
    String table = "Aa_REALTIME";
    String otherTable = "BB_REALTIME";
    assertThat(table).hasSameHashCodeAs(otherTable);
    TableDataManager oldManager = mock(TableDataManager.class);
    TableDataManager otherManager = mock(TableDataManager.class);
    CountDownLatch shutdownEntered = new CountDownLatch(1);
    CountDownLatch finishShutdown = new CountDownLatch(1);
    TestInstanceDataManager instance = new TestInstanceDataManager(name -> name.equals(table)
        ? oldManager
        : otherManager);
    doAnswer(invocation -> {
      shutdownEntered.countDown();
      await(finishShutdown);
      return null;
    }).when(oldManager).shutDown();
    instance.addConsumingSegment(table, "old");
    FutureTask<Void> deletion = new FutureTask<>(() -> {
      instance.deleteTable(table, 1L);
      return null;
    });
    Thread deletionThread = new Thread(deletion, "delete-other-table");
    FutureTask<Void> creation = new FutureTask<>(() -> {
      instance.addConsumingSegment(otherTable, "other");
      return null;
    });
    Thread creationThread = new Thread(creation, "create-other-table");
    try {
      deletionThread.start();
      await(shutdownEntered);
      creationThread.start();
      creation.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      verify(otherManager).addConsumingSegment("other");
    } finally {
      finishShutdown.countDown();
      join(deletionThread);
      join(creationThread);
    }
    deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }

  @Test(dataProvider = "segmentTypes")
  public void testSegmentCallbackDoesNotHoldLifecycleLock(boolean consuming)
      throws Exception {
    TableDataManager manager = mock(TableDataManager.class);
    CountDownLatch addEntered = new CountDownLatch(1);
    CountDownLatch finishAdd = new CountDownLatch(1);
    if (consuming) {
      doAnswer(invocation -> {
        addEntered.countDown();
        await(finishAdd);
        return null;
      }).when(manager).addConsumingSegment(anyString());
    } else {
      doAnswer(invocation -> {
        addEntered.countDown();
        await(finishAdd);
        return null;
      }).when(manager).addOnlineSegment(anyString());
    }
    TestInstanceDataManager instance = new TestInstanceDataManager(name -> manager);
    FutureTask<Void> add = new FutureTask<>(() -> {
      addSegment(instance, "callback_REALTIME", "segment", consuming);
      return null;
    });
    Thread addThread = new Thread(add, "add-segment");
    FutureTask<Void> deletion = new FutureTask<>(() -> {
      instance.deleteTable("callback_REALTIME", 1L);
      return null;
    });
    Thread deletionThread = new Thread(deletion, "delete-during-add");
    try {
      addThread.start();
      await(addEntered);
      deletionThread.start();
      deletion.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      verify(manager).shutDown();
    } finally {
      finishAdd.countDown();
      join(addThread);
      join(deletionThread);
    }
    add.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }

  @Test
  public void testShutdownFailureReleasesLifecycleLock()
      throws Exception {
    TableDataManager oldManager = mock(TableDataManager.class);
    TableDataManager replacement = mock(TableDataManager.class);
    RuntimeException failure = new IllegalStateException("shutdown failure");
    doThrow(failure).when(oldManager).shutDown();
    AtomicInteger creations = new AtomicInteger();
    TestInstanceDataManager instance = new TestInstanceDataManager(name ->
        creations.getAndIncrement() == 0 ? oldManager : replacement);
    instance.addConsumingSegment("failure_REALTIME", "old");
    assertThatThrownBy(() -> instance.deleteTable("failure_REALTIME", 1L))
        .isInstanceOf(IllegalStateException.class);
    assertThat(instance.getTableDataManager("failure_REALTIME")).isNull();
    FutureTask<Void> creation = new FutureTask<>(() -> {
      instance.addConsumingSegment("failure_REALTIME", "new");
      return null;
    });
    Thread creationThread = new Thread(creation, "create-after-shutdown-failure");
    try {
      creationThread.start();
      creation.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      verify(replacement).addConsumingSegment("new");
    } finally {
      join(creationThread);
    }
  }

  @Test
  public void testCreationFailureReleasesLifecycleLock()
      throws Exception {
    TableDataManager manager = mock(TableDataManager.class);
    AtomicInteger creations = new AtomicInteger();
    TestInstanceDataManager instance = new TestInstanceDataManager(name -> {
      if (creations.getAndIncrement() == 0) {
        throw new IllegalStateException("creation failure");
      }
      return manager;
    });
    assertThatThrownBy(() -> instance.addOnlineSegment("failure_REALTIME", "first"))
        .isInstanceOf(IllegalStateException.class);
    FutureTask<Void> creation = new FutureTask<>(() -> {
      instance.addOnlineSegment("failure_REALTIME", "second");
      return null;
    });
    Thread creationThread = new Thread(creation, "retry-creation");
    try {
      creationThread.start();
      creation.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
      verify(manager).addOnlineSegment("second");
    } finally {
      join(creationThread);
    }
  }

  private static void addSegment(HelixInstanceDataManager instance, String table, String segment, boolean consuming)
      throws Exception {
    if (consuming) {
      instance.addConsumingSegment(table, segment);
    } else {
      instance.addOnlineSegment(table, segment);
    }
  }

  private static void await(CountDownLatch latch)
      throws InterruptedException {
    assertThat(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS))
        .as("Timed out waiting for controlled lifecycle operation")
        .isTrue();
  }

  private static void join(Thread thread)
      throws InterruptedException {
    thread.join(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS));
    assertThat(thread.isAlive()).as("Lifecycle worker did not terminate").isFalse();
  }

  /// Supplies controlled table instances while exercising the real instance manager's map and lifecycle operations.
  private static class TestInstanceDataManager extends HelixInstanceDataManager {
    private final Function<String, TableDataManager> _factory;

    TestInstanceDataManager(Function<String, TableDataManager> factory) {
      _factory = factory;
      _recentlyDeletedTables = CacheBuilder.newBuilder().build();
    }

    @Override
    TableDataManager createTableDataManager(String tableNameWithType) {
      return _factory.apply(tableNameWithType);
    }
  }
}
