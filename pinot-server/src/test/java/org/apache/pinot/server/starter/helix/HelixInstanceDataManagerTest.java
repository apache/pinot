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

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Map;
import java.util.concurrent.Future;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.helix.HelixManager;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.core.data.manager.realtime.SegmentBuildTimeLeaseExtender;
import org.apache.pinot.segment.local.utils.ServerReloadJobStatusCache;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.stream.LongMsgOffset;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.utils.CommonConstants.Server.INSTANCE_DATA_DIR;
import static org.apache.pinot.spi.utils.CommonConstants.Server.INSTANCE_DATA_DIR_FAIL_ON_MISSING;
import static org.apache.pinot.spi.utils.CommonConstants.Server.INSTANCE_ID;
import static org.apache.pinot.spi.utils.CommonConstants.Server.INSTANCE_SEGMENT_TAR_DIR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;


public class HelixInstanceDataManagerTest {

  private HelixInstanceDataManager _helixInstanceDataManager;
  private File _testDir;
  private File _testInstanceDataDir;
  private File _testInstanceSegmentTarDir;

  @BeforeClass
  public void setUp()
      throws Exception {
    _testDir = Files.createTempDirectory("pinot-instance-data-manager-test").toFile();
    _testInstanceDataDir = new File(_testDir, "data");
    _testInstanceSegmentTarDir = new File(_testDir, "segmentTar");
    _helixInstanceDataManager = createInstanceDataManager(new PinotConfiguration(Map.of(INSTANCE_ID, "testInstance",
        INSTANCE_DATA_DIR, _testInstanceDataDir.toString(), INSTANCE_SEGMENT_TAR_DIR,
        _testInstanceSegmentTarDir.toString())));
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() {
    FileUtils.deleteQuietly(_testDir);
  }

  private static HelixInstanceDataManager createInstanceDataManager(PinotConfiguration config)
      throws Exception {
    HelixInstanceDataManager manager = new HelixInstanceDataManager();
    FieldUtils.writeField(manager, "_instanceDataManagerConfig", new HelixInstanceDataManagerConfig(config), true);
    return manager;
  }

  @Test
  public void testShuttingDownOneServerPreservesLeaseRenewalForAnother()
      throws Exception {
    HelixInstanceDataManager survivor = startDataManager("survivor");
    try {
      String table = "leaseOwnerTest_REALTIME";
      SegmentBuildTimeLeaseExtender extender = SegmentBuildTimeLeaseExtender.getOrCreate(survivor.getInstanceId(),
          mock(ServerMetrics.class), table);
      try {
        extender.addSegment("segment", 120_000L, new LongMsgOffset(0L));
        Map<?, ?> leases = (Map<?, ?>) FieldUtils.readField(extender, "_segmentToFutureMap", true);
        Future<?> lease = (Future<?>) leases.get("segment");
        HelixInstanceDataManager other = startDataManager("other");
        try {
          SegmentBuildTimeLeaseExtender.getOrCreate(other.getInstanceId(), mock(ServerMetrics.class), table).shutDown();
        } finally {
          other.shutDown();
        }
        assertThat(lease).isNotCancelled();
        assertThat(SegmentBuildTimeLeaseExtender.getLeaseExtender(survivor.getInstanceId(), table)).isSameAs(extender);
        extender.addSegment("nextSegment", 120_000L, new LongMsgOffset(1L));
      } finally {
        extender.shutDown();
      }
    } finally {
      survivor.shutDown();
    }
    assertThat(SegmentBuildTimeLeaseExtender.isExecutorShutdown()).isTrue();
  }

  private HelixInstanceDataManager startDataManager(String instanceId)
      throws Exception {
    HelixManager helixManager = mock(HelixManager.class);
    doReturn(mock(ZkHelixPropertyStore.class)).when(helixManager).getHelixPropertyStore();
    PinotConfiguration config = new PinotConfiguration(Map.of(INSTANCE_ID, instanceId,
        INSTANCE_DATA_DIR, new File(_testDir, instanceId + "/data").toString(),
        INSTANCE_SEGMENT_TAR_DIR, new File(_testDir, instanceId + "/tar").toString()));
    HelixInstanceDataManager manager = new HelixInstanceDataManager();
    manager.init(config, helixManager, mock(ServerMetrics.class), null, new ServerReloadJobStatusCache(instanceId));
    manager.start();
    return manager;
  }

  @Test
  public void testInitInstanceDataDirCreatesDirectory() {
    if (_testInstanceDataDir.exists()) {
      FileUtils.deleteQuietly(_testInstanceDataDir);
    }

    _helixInstanceDataManager.initInstanceDataDir();

    assertThat(_testInstanceDataDir).as("Instance data directory should be created.").exists();
  }

  @Test
  public void testInitInstanceDataDirFailsOnMissingDirectory()
      throws Exception {
    File tempDir = Files.createTempDirectory("pinot-data-dir-test").toFile();
    File dataDir = new File(tempDir, "disk/data");
    try {
      HelixInstanceDataManager manager = createInstanceDataManager(new PinotConfiguration(Map.of(INSTANCE_ID,
          "testInstance", INSTANCE_DATA_DIR, dataDir.toString(), INSTANCE_DATA_DIR_FAIL_ON_MISSING, true)));
      assertThatThrownBy(manager::initInstanceDataDir)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContainingAll(dataDir.toString(), "pinot.server.instance.dataDir.failOnMissing=true");
      assertThat(dataDir.getParentFile()).as("Missing data directory must not be created.").doesNotExist();

      assertThat(dataDir.mkdirs()).as("Failed to prepare data directory.").isTrue();
      manager.initInstanceDataDir();
      assertThat(dataDir).isDirectory();
    } finally {
      FileUtils.deleteDirectory(tempDir);
    }
  }

  @Test
  public void testInitInstanceDataDirCleansUpTempDirs() {
    File tableDir = new File(_testInstanceDataDir, "tableA_OFFLINE");
    assertThat(tableDir.mkdirs()).as("Failed to create temp directory.").isTrue();

    _helixInstanceDataManager.initInstanceDataDir();

    assertThat(tableDir).as("Temporary directory should be deleted.").doesNotExist();
  }

  @Test
  public void testInitInstanceDataDirThrowsIfNotWritable() {
    if (!_testInstanceDataDir.exists()) {
      assertThat(_testInstanceDataDir.mkdirs()).as("Failed to create test directory.").isTrue();
    }
    _testInstanceDataDir.setWritable(false);

    try {
      assertThatThrownBy(() -> _helixInstanceDataManager.initInstanceDataDir(),
          "Expected IllegalStateException due to non-writable directory.")
          .isInstanceOf(IllegalStateException.class);
    } finally {
      _testInstanceDataDir.setWritable(true);
    }
  }

  @Test
  public void testDirectoryWritabilityCheckDoesNotLeaveProbeFile()
      throws IOException {
    if (!_testInstanceDataDir.exists()) {
      assertThat(_testInstanceDataDir.mkdirs()).as("Failed to create test directory.").isTrue();
    } else {
      FileUtils.cleanDirectory(_testInstanceDataDir);
    }

    HelixInstanceDataManager.ensureDirectoryWritable(_testInstanceDataDir, "instance data dir");

    assertThat(_testInstanceDataDir.listFiles())
        .as("Expected test directory to remain listable after writability check.").isNotNull()
        .as("Writability check should not leave probe files behind.").isEmpty();
  }

  @Test
  public void testInitInstanceSegmentTarDirCreatesDirectory() {
    if (_testInstanceSegmentTarDir.exists()) {
      FileUtils.deleteQuietly(_testInstanceSegmentTarDir);
    }

    _helixInstanceDataManager.initInstanceSegmentTarDir();

    assertThat(_testInstanceSegmentTarDir).as("Instance segment tar directory should be created.").exists();
  }

  @Test
  public void testInitInstanceSegmentTarDirThrowsIfNotWritable() {
    if (!_testInstanceSegmentTarDir.exists()) {
      assertThat(_testInstanceSegmentTarDir.mkdirs()).as("Failed to create test directory.").isTrue();
    }
    _testInstanceSegmentTarDir.setWritable(false);

    try {
      assertThatThrownBy(() -> _helixInstanceDataManager.initInstanceSegmentTarDir(),
          "Expected IllegalStateException due to non-writable directory.")
          .isInstanceOf(IllegalStateException.class);
    } finally {
      _testInstanceSegmentTarDir.setWritable(true);
    }
  }
}
