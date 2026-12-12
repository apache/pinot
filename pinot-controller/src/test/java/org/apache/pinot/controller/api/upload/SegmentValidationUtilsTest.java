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
package org.apache.pinot.controller.api.upload;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.ws.rs.core.Response;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.metrics.ControllerMeter;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.api.upload.SegmentUploadSourcePolicy.Mode;
import org.apache.pinot.controller.validation.StorageQuotaChecker;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.config.table.QuotaEnforcementMode;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.assignment.InstanceAssignmentConfig;
import org.apache.pinot.spi.config.table.assignment.InstancePartitionsType;
import org.apache.pinot.spi.config.table.assignment.InstanceReplicaGroupPartitionConfig;
import org.apache.pinot.spi.config.table.assignment.InstanceTagPoolConfig;
import org.apache.pinot.spi.config.table.assignment.SegmentAssignmentConfig;
import org.apache.pinot.spi.filesystem.PinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.plugin.PluginManager;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.MockedStatic;
import org.testng.annotations.Test;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.expectThrows;


public class SegmentValidationUtilsTest {
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testSegment";
  private static final String PARTITION_COLUMN = "pk";
  private static final int NUM_PARTITIONS = 4;

  @Test
  public void testLocalMetadataCopySource()
      throws IOException {
    Path tempDir = Files.createTempDirectory("metadata-copy-source");
    try {
      Path dataDir = Files.createDirectory(tempDir.resolve("deep-store"));
      Path tableDir = Files.createDirectory(dataDir.resolve(RAW_TABLE_NAME));
      Path localStage = Files.createFile(tableDir.resolve(SEGMENT_NAME + ".tmp"));
      Path extraDir = Files.createDirectory(tempDir.resolve("staging,daily"));
      Path externalStage = Files.createFile(extraDir.resolve("segment+part.tar.gz"));
      Path otherDir = Files.createDirectory(tempDir.resolve("staging,daily-other"));
      Path otherStage = Files.createFile(otherDir.resolve("segment.tar.gz"));
      Path link = Files.createSymbolicLink(tableDir.resolve("link.tar.gz"), otherStage);

      ControllerConf conf = new ControllerConf();
      String stagingUri = extraDir.toUri().toString().replace(",", "%2C");
      String tableStagingEntry = RAW_TABLE_NAME + "=" + stagingUri;
      conf.setProperty(ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES, tableStagingEntry);
      List<String> stagingDirs = conf.getSegmentUploadAllowedSources(RAW_TABLE_NAME);
      assertEquals(conf.getSegmentUploadAllowedSources(RAW_TABLE_NAME.toLowerCase(Locale.ROOT)), List.of());

      String shared = "s3://shared/staging=approved/";
      conf.setProperty(ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES, shared + "," + tableStagingEntry);
      assertEquals(conf.getSegmentUploadAllowedSources(null), List.of(shared));
      assertEquals(conf.getSegmentUploadAllowedSources(RAW_TABLE_NAME), List.of(shared, stagingUri));

      URI dataUri = URI.create(dataDir.toUri().toString().replaceFirst("/$", ""));
      SegmentUploadSourcePolicy managed = new SegmentUploadSourcePolicy(dataUri, List.of());
      SegmentUploadSourcePolicy staging = new SegmentUploadSourcePolicy(dataDir.toUri(), stagingDirs);
      String managedUri = URIUtils.getPath(dataUri.toString(), RAW_TABLE_NAME, SEGMENT_NAME + ".tmp");
      assertEquals(managed.validate(localStage.toUri(), RAW_TABLE_NAME, Mode.METADATA_COPY).toString(), managedUri);
      String externalUri = externalStage.toUri().toString().replace("+", "%2B");
      for (Mode mode : List.of(Mode.METADATA_COPY, Mode.METADATA_REFERENCE, Mode.SEGMENT_REFERENCE)) {
        assertEquals(staging.validate(URI.create(externalUri), RAW_TABLE_NAME, mode).toString(),
            externalStage.toRealPath().toUri().toString().replace("+", "%2B"));
        for (Path rejected : List.of(otherStage, link, tableDir, extraDir)) {
          assertThrows(IllegalArgumentException.class, () -> staging.validate(rejected.toUri(), RAW_TABLE_NAME, mode));
        }
      }
      Files.delete(localStage);
      assertEquals(managed.validate(localStage.toUri(), RAW_TABLE_NAME, Mode.METADATA_COPY).toString(), managedUri);
      assertThrows(IllegalArgumentException.class,
          () -> managed.validate(localStage.toUri(), RAW_TABLE_NAME, Mode.SEGMENT_REFERENCE));
    } finally {
      FileUtils.deleteDirectory(tempDir.toFile());
    }
  }

  @Test
  public void testRemoteMetadataCopySource() {
    URI dataDir = URI.create("gs://deep-store/segments/");
    SegmentUploadSourcePolicy policy = new SegmentUploadSourcePolicy(dataDir, List.of("gs://deep-store/jobs/"));
    URI source = URI.create("gs://deep-store/jobs/run/part.tar.gz");
    URI managed = URI.create("gs://deep-store/segments/" + RAW_TABLE_NAME + "/part.tar.gz");
    for (Mode mode : List.of(Mode.METADATA_COPY, Mode.METADATA_REFERENCE)) {
      assertEquals(policy.validate(source, RAW_TABLE_NAME, mode), source);
      assertEquals(policy.validate(managed, RAW_TABLE_NAME, mode), managed);
      for (String rejected : List.of("gs://other-bucket/jobs/run/part.tar.gz",
          "gs://deep-store/jobs-other/run/part.tar.gz", "gs://deep-store/jobs/%2e%2e/part.tar.gz",
          "gs://deep-store/jobs", "gs://deep-store/segments/" + RAW_TABLE_NAME + "/nested/part.tar.gz")) {
        assertThrows(IllegalArgumentException.class, () -> policy.validate(URI.create(rejected), RAW_TABLE_NAME, mode));
      }
    }
    URI azureData = URI.create("abfss://deep@account.example/segments");
    String azureStage = "abfss://stage@account.example/jobs";
    SegmentUploadSourcePolicy azure = new SegmentUploadSourcePolicy(azureData, List.of(azureStage));
    assertThrows(IllegalArgumentException.class,
        () -> azure.validate(URI.create(azureStage + "/part.tar.gz"), RAW_TABLE_NAME, Mode.METADATA_COPY));
  }

  @Test
  public void testHadoopMetadataSources()
      throws ClassNotFoundException {
    PluginManager pluginManager = mock(PluginManager.class);
    doReturn(PinotFS.class).when(pluginManager).loadClass("org.apache.pinot.plugin.filesystem.HadoopPinotFS");
    try (MockedStatic<PluginManager> plugins = mockStatic(PluginManager.class);
        MockedStatic<PinotFSFactory> fileSystems = mockStatic(PinotFSFactory.class)) {
      plugins.when(PluginManager::get).thenReturn(pluginManager);
      fileSystems.when(() -> PinotFSFactory.isSchemeSupported("hdfs")).thenReturn(true);
      fileSystems.when(() -> PinotFSFactory.isSchemeRegisteredWith("hdfs", PinotFS.class)).thenReturn(true);

      URI reingestionSource = URI.create("hdfs://nn:8020/segments//" + RAW_TABLE_NAME + "/part.tar.gz");
      for (String dataDir : List.of("hdfs://nn:8020/segments", "hdfs://nn:8020/segments/")) {
        SegmentUploadSourcePolicy policy = new SegmentUploadSourcePolicy(URI.create(dataDir), List.of());
        assertEquals(policy.validate(reingestionSource, RAW_TABLE_NAME, Mode.METADATA_COPY), reingestionSource);
      }

      String staging = "hdfs://nn:8020/jobs/out";
      SegmentUploadSourcePolicy policy =
          new SegmentUploadSourcePolicy(URI.create("file:///var/pinot/segments"), List.of(staging));
      URI source = URI.create(staging + "/part.tar.gz");
      assertEquals(policy.validate(source, RAW_TABLE_NAME, Mode.METADATA_REFERENCE), source);
      assertThrows(IllegalArgumentException.class, () -> policy.validate(source, RAW_TABLE_NAME, Mode.METADATA_COPY));
      assertThrows(IllegalArgumentException.class, () -> policy.validate(source, RAW_TABLE_NAME, Mode.REALTIME_COMMIT));

      URI hadoopDataDir = URI.create("hdfs://nn:8020/segments");
      SegmentUploadSourcePolicy managed = new SegmentUploadSourcePolicy(hadoopDataDir, List.of());
      assertEquals(managed.validate(reingestionSource, RAW_TABLE_NAME, Mode.REALTIME_COMMIT), reingestionSource);
      for (String alias : List.of("hdfs:///segments/" + RAW_TABLE_NAME, "hdfs://nn/segments/" + RAW_TABLE_NAME)) {
        URI aliasSource = URI.create(alias + "/part.tar.gz");
        SegmentUploadSourcePolicy legacyCommit = new SegmentUploadSourcePolicy(hadoopDataDir, List.of(alias));
        assertThrows(IllegalArgumentException.class,
            () -> managed.validate(aliasSource, RAW_TABLE_NAME, Mode.REALTIME_COMMIT));
        assertEquals(legacyCommit.validate(aliasSource, RAW_TABLE_NAME, Mode.REALTIME_COMMIT), aliasSource);
        assertThrows(IllegalArgumentException.class,
            () -> legacyCommit.validate(aliasSource, RAW_TABLE_NAME, Mode.METADATA_COPY));
        URI differentDirectory = URI.create(alias + "-other/part.tar.gz");
        assertThrows(IllegalArgumentException.class,
            () -> legacyCommit.validate(differentDirectory, RAW_TABLE_NAME, Mode.REALTIME_COMMIT));
        URI differentAuthority = URI.create("hdfs://other/segments/" + RAW_TABLE_NAME + "/part.tar.gz");
        assertThrows(IllegalArgumentException.class,
            () -> legacyCommit.validate(differentAuthority, RAW_TABLE_NAME, Mode.REALTIME_COMMIT));
      }

      fileSystems.when(() -> PinotFSFactory.isSchemeRegisteredWith("hdfs", PinotFS.class)).thenReturn(false);
      SegmentUploadSourcePolicy customProvider =
          new SegmentUploadSourcePolicy(URI.create("hdfs://nn:8020/segments"), List.of());
      assertThrows(IllegalArgumentException.class,
          () -> customProvider.validate(reingestionSource, RAW_TABLE_NAME, Mode.METADATA_COPY));
      String alias = "hdfs:///segments/" + RAW_TABLE_NAME;
      SegmentUploadSourcePolicy customCommit = new SegmentUploadSourcePolicy(hadoopDataDir, List.of(alias));
      assertThrows(IllegalArgumentException.class,
          () -> customCommit.validate(URI.create(alias + "/part.tar.gz"), RAW_TABLE_NAME, Mode.REALTIME_COMMIT));
    }
  }

  @Test
  public void testValidateConfiguredUploadSources() {
    ControllerConf conf = new ControllerConf();
    String shared = "/var/pinot/staging";
    conf.setProperty(ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES,
        List.of(shared, RAW_TABLE_NAME + "=gs://deep-store"));
    SegmentUploadSourcePolicy.validateConfiguredSources(conf);
    conf.setProperty(ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES,
        List.of(shared, RAW_TABLE_NAME + "=https://staging.example/invalid prefix"));
    IllegalArgumentException exception =
        expectThrows(IllegalArgumentException.class, () -> SegmentUploadSourcePolicy.validateConfiguredSources(conf));
    assertEquals(exception.getMessage(), "Invalid URI in " + ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES);
  }

  @Test
  public void testHttpUploadRequiresCopyMode() {
    String staging = "https://staging.example/orders/";
    URI source = URI.create(staging + "segment.tar.gz");
    SegmentUploadSourcePolicy policy =
        new SegmentUploadSourcePolicy(URI.create("file:///var/pinot/deep-store"), List.of(staging));
    assertEquals(policy.validate(source, RAW_TABLE_NAME, Mode.URI_COPY), source);
    for (Mode mode : List.of(Mode.URI_REFERENCE, Mode.SEGMENT_REFERENCE, Mode.METADATA_REFERENCE,
        Mode.METADATA_COPY, Mode.REALTIME_COMMIT)) {
      assertThrows(IllegalArgumentException.class, () -> policy.validate(source, RAW_TABLE_NAME, mode));
    }
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataAcceptsSinglePartitionId() {
    SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadata(Set.of(2)),
        getOfflineUpsertTableConfig());
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataAcceptsInstanceAssignmentPartitionColumn() {
    InstanceAssignmentConfig instanceAssignmentConfig =
        new InstanceAssignmentConfig(new InstanceTagPoolConfig("DefaultTenant", false, 0, null), null,
            new InstanceReplicaGroupPartitionConfig(true, 0, 0, 0, 1, 0, false, PARTITION_COLUMN), null, false);
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setInstanceAssignmentConfigMap(Map.of(InstancePartitionsType.OFFLINE.name(), instanceAssignmentConfig))
        .build();

    SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadata(Set.of(2)), tableConfig);
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataAcceptsSingleSegmentPartitionConfigColumn() {
    SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadata(Set.of(2)),
        getOfflineUpsertTableConfigWithSegmentPartitionConfig());
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataRejectsMultipleIdsWithSingleSegmentPartitionConfigColumn() {
    ControllerApplicationException exception = expectThrows(ControllerApplicationException.class,
        () -> SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadata(Set.of(1, 2)),
            getOfflineUpsertTableConfigWithSegmentPartitionConfig()));
    assertEquals(exception.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataRejectsMultiplePartitionIds() {
    ControllerApplicationException exception = expectThrows(ControllerApplicationException.class,
        () -> SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadata(Set.of(1, 2)),
            getOfflineUpsertTableConfig()));
    assertEquals(exception.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataRejectsMissingPartitionId() {
    ControllerApplicationException exception = expectThrows(ControllerApplicationException.class,
        () -> SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadata(null),
            getOfflineUpsertTableConfig()));
    assertEquals(exception.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataRejectsMissingPartitionColumnMetadata() {
    ControllerApplicationException exception = expectThrows(ControllerApplicationException.class,
        () -> SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadataWithoutPartitionColumn(),
            getOfflineUpsertTableConfig()));
    assertEquals(exception.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataSkipsNonUpsertTable() {
    SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadata(Set.of(1)),
        new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build());
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataSkipsTableWithoutPartitionColumn() {
    SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadata(Set.of(1)),
        new TableConfigBuilder(TableType.OFFLINE)
            .setTableName(RAW_TABLE_NAME)
            .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
            .build());
  }

  @Test
  public void testValidateUpsertSegmentPartitionMetadataDoesNotValidateTablePartitionConfigCardinality() {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setSegmentPartitionConfig(new SegmentPartitionConfig(Map.of(PARTITION_COLUMN,
            new ColumnPartitionConfig("Murmur", NUM_PARTITIONS), "otherPartitionColumn",
            new ColumnPartitionConfig("Modulo", NUM_PARTITIONS))))
        .setSegmentAssignmentConfigMap(Map.of(InstancePartitionsType.OFFLINE.name(),
            new SegmentAssignmentConfig(null, PARTITION_COLUMN)))
        .build();

    SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(mockSegmentMetadata(Set.of(1)), tableConfig);
  }

  @Test
  public void testRejectUploadSkippedWhenDisabled() {
    long now = System.currentTimeMillis();
    TableConfig tableConfig = getRetentionTableConfig(TableType.OFFLINE);
    SegmentValidationUtils.rejectUploadIfOutOfRetention(mockRetentionSegmentMetadata(now - TimeUnit.DAYS.toMillis(30)),
        tableConfig, now, false, null);
  }

  @Test
  public void testRejectUploadSkippedForOfflineRefresh() {
    long now = System.currentTimeMillis();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setRetentionTimeUnit("DAYS")
        .setRetentionTimeValue("7")
        .setSegmentPushType("REFRESH")
        .build();
    SegmentValidationUtils.rejectUploadIfOutOfRetention(mockRetentionSegmentMetadata(now - TimeUnit.DAYS.toMillis(30)),
        tableConfig, now, true, null);
  }

  @Test
  public void testRejectUploadSkippedWhenRetentionInvalid() {
    long now = System.currentTimeMillis();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setRetentionTimeUnit("BAD")
        .setRetentionTimeValue("7")
        .build();
    SegmentValidationUtils.rejectUploadIfOutOfRetention(mockRetentionSegmentMetadata(now - TimeUnit.DAYS.toMillis(30)),
        tableConfig, now, true, null);
  }

  @Test
  public void testRejectUploadWhenEnabledAndSegmentOutOfRetention() {
    long now = System.currentTimeMillis();
    TableConfig tableConfig = getRetentionTableConfig(TableType.OFFLINE);
    ControllerMetrics controllerMetrics = mock(ControllerMetrics.class);
    ControllerApplicationException exception = expectThrows(ControllerApplicationException.class,
        () -> SegmentValidationUtils.rejectUploadIfOutOfRetention(
            mockRetentionSegmentMetadata(now - TimeUnit.DAYS.toMillis(30)), tableConfig, now, true,
            controllerMetrics));
    assertEquals(exception.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verify(controllerMetrics).addMeteredGlobalValue(ControllerMeter.OUT_OF_RETENTION_SEGMENT_UPLOAD_REJECTED, 1L);
  }

  @Test
  public void testRejectUploadAllowsRecentSegment() {
    long now = System.currentTimeMillis();
    TableConfig tableConfig = getRetentionTableConfig(TableType.OFFLINE);
    SegmentValidationUtils.rejectUploadIfOutOfRetention(mockRetentionSegmentMetadata(now - TimeUnit.DAYS.toMillis(1)),
        tableConfig, now, true, null);
  }

  @Test
  public void testRejectUploadDoesNotUseIndexCreationTimeFallback() {
    long now = System.currentTimeMillis();
    TableConfig tableConfig = getRetentionTableConfig(TableType.OFFLINE);
    SegmentMetadata segmentMetadata = mockRetentionSegmentMetadata(-1);
    when(segmentMetadata.getIndexCreationTime()).thenReturn(now - TimeUnit.DAYS.toMillis(30));
    SegmentValidationUtils.rejectUploadIfOutOfRetention(segmentMetadata, tableConfig, now, true, null);
  }

  @Test
  public void testRejectUploadSkippedWhenRetentionNotConfigured() {
    long now = System.currentTimeMillis();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
    SegmentValidationUtils.rejectUploadIfOutOfRetention(mockRetentionSegmentMetadata(now - TimeUnit.DAYS.toMillis(30)),
        tableConfig, now, true, null);
  }

  @Test
  public void testRejectUploadThrowsWhenOutOfRetentionAndMetricsNull() {
    long now = System.currentTimeMillis();
    TableConfig tableConfig = getRetentionTableConfig(TableType.OFFLINE);
    ControllerApplicationException exception = expectThrows(ControllerApplicationException.class,
        () -> SegmentValidationUtils.rejectUploadIfOutOfRetention(
            mockRetentionSegmentMetadata(now - TimeUnit.DAYS.toMillis(30)), tableConfig, now, true, null));
    assertEquals(exception.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
  }

  @Test
  public void testRejectUploadRealtimeOutOfRetentionThrows() {
    long now = System.currentTimeMillis();
    TableConfig tableConfig = getRetentionTableConfig(TableType.REALTIME);
    ControllerApplicationException exception = expectThrows(ControllerApplicationException.class,
        () -> SegmentValidationUtils.rejectUploadIfOutOfRetention(
            mockRetentionSegmentMetadata(now - TimeUnit.DAYS.toMillis(30)), tableConfig, now, true, null));
    assertEquals(exception.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
  }

  private static TableConfig getRetentionTableConfig(TableType tableType) {
    return new TableConfigBuilder(tableType)
        .setTableName(RAW_TABLE_NAME)
        .setRetentionTimeUnit("DAYS")
        .setRetentionTimeValue("7")
        .build();
  }

  private static TableConfig getOfflineUpsertTableConfig() {
    return new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setSegmentAssignmentConfigMap(Map.of(InstancePartitionsType.OFFLINE.name(),
            new SegmentAssignmentConfig(null, PARTITION_COLUMN)))
        .build();
  }

  private static TableConfig getOfflineUpsertTableConfigWithSegmentPartitionConfig() {
    return new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(RAW_TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setSegmentPartitionConfig(new SegmentPartitionConfig(Map.of(PARTITION_COLUMN,
            new ColumnPartitionConfig("Murmur", NUM_PARTITIONS))))
        .build();
  }

  private static SegmentMetadata mockSegmentMetadata(Set<Integer> partitions) {
    ColumnMetadata columnMetadata = mockColumnMetadata(partitions);
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn(SEGMENT_NAME);
    when(segmentMetadata.getColumnMetadataFor(PARTITION_COLUMN)).thenReturn(columnMetadata);
    return segmentMetadata;
  }

  private static SegmentMetadata mockSegmentMetadataWithoutPartitionColumn() {
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn(SEGMENT_NAME);
    when(segmentMetadata.getColumnMetadataFor(PARTITION_COLUMN)).thenReturn(null);
    return segmentMetadata;
  }

  private static SegmentMetadata mockRetentionSegmentMetadata(long endTimeMs) {
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getTimeUnit()).thenReturn(TimeUnit.MILLISECONDS);
    when(segmentMetadata.getEndTime()).thenReturn(endTimeMs);
    when(segmentMetadata.getName()).thenReturn(SEGMENT_NAME);
    return segmentMetadata;
  }

  private static ColumnMetadata mockColumnMetadata(Set<Integer> partitions) {
    ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
    when(columnMetadata.getPartitions()).thenReturn(partitions);
    return columnMetadata;
  }

  @Test
  public void testCheckStorageQuotaThrowsWhenEnforced()
      throws Exception {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
    StorageQuotaChecker quotaChecker = mock(StorageQuotaChecker.class);
    when(quotaChecker.isSegmentStorageWithinQuota(tableConfig, SEGMENT_NAME, 1024, 4096))
        .thenReturn(StorageQuotaChecker.failure("over quota"));
    when(quotaChecker.getEnforcementMode(tableConfig)).thenReturn(QuotaEnforcementMode.ENFORCED);

    assertThrows(ControllerApplicationException.class,
        () -> SegmentValidationUtils.checkStorageQuota(SEGMENT_NAME, 1024, 4096, tableConfig, quotaChecker));
  }

  @Test
  public void testCheckStorageQuotaDoesNotThrowInShadowMode()
      throws Exception {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
    StorageQuotaChecker quotaChecker = mock(StorageQuotaChecker.class);
    when(quotaChecker.isSegmentStorageWithinQuota(tableConfig, SEGMENT_NAME, 1024, 4096))
        .thenReturn(StorageQuotaChecker.failure("over quota"));
    when(quotaChecker.getEnforcementMode(tableConfig)).thenReturn(QuotaEnforcementMode.SHADOW);

    // should not throw despite the quota breach
    SegmentValidationUtils.checkStorageQuota(SEGMENT_NAME, 1024, 4096, tableConfig, quotaChecker);
  }
}
