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

import java.io.File;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.io.FileUtils;
import org.apache.helix.model.IdealState;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.FileUploadDownloadClient.FileUploadType;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.ingestion.batch.spec.Constants;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;


public class ZKOperatorTest {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "ZKOperatorTest");
  private static final File SEGMENT_DIR = new File(TEMP_DIR, "segmentDir");
  private static final File DATA_DIR = new File(TEMP_DIR, "dataDir");
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String OFFLINE_TABLE_NAME = TableNameBuilder.OFFLINE.tableNameWithType(RAW_TABLE_NAME);
  private static final String REALTIME_TABLE_NAME = TableNameBuilder.REALTIME.tableNameWithType(RAW_TABLE_NAME);
  private static final String TIME_COLUMN = "timeColumn";
  private static final String SEGMENT_NAME = "testSegment";
  // NOTE: The FakeStreamConsumerFactory will create 2 stream partitions. Use partition 2 to avoid conflict.
  private static final String LLC_SEGMENT_NAME =
      new LLCSegmentName(RAW_TABLE_NAME, 2, 0, System.currentTimeMillis()).getSegmentName();

  private static final TableConfig OFFLINE_TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
  private static final TableConfig REALTIME_TABLE_CONFIG =
      new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
          .setTimeColumnName(TIME_COLUMN)
          .setStreamConfigs(getStreamConfigs())
          .setNumReplicas(1)
          .build();
  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
      .addDateTime(TIME_COLUMN, DataType.TIMESTAMP, "1:MILLISECONDS:TIMESTAMP", "1:MILLISECONDS")
      .build();

  private static final ControllerTest TEST_INSTANCE = ControllerTest.getInstance();

  private PinotHelixResourceManager _resourceManager;

  private static Map<String, String> getStreamConfigs() {
    Map<String, String> streamConfigs = new HashMap<>();
    streamConfigs.put("streamType", "kafka");
    streamConfigs.put("stream.kafka.topic.name", "kafkaTopic");
    streamConfigs.put("stream.kafka.decoder.class.name",
        "org.apache.pinot.plugin.stream.kafka.KafkaAvroMessageDecoder");
    streamConfigs.put("stream.kafka.consumer.factory.class.name",
        "org.apache.pinot.core.realtime.impl.fakestream.FakeStreamConsumerFactory");
    return streamConfigs;
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(TEMP_DIR);
    TEST_INSTANCE.setupSharedStateAndValidate();
    _resourceManager = TEST_INSTANCE.getHelixResourceManager();
    _resourceManager.addSchema(SCHEMA, false, false);
    _resourceManager.addTable(OFFLINE_TABLE_CONFIG);
    _resourceManager.addTable(REALTIME_TABLE_CONFIG);
  }

  private File generateSegment()
      throws Exception {
    Schema schema =
        new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME).addSingleValueDimension("colA", DataType.INT).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();

    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    File outputDir = new File(SEGMENT_DIR, "segment");
    config.setOutDir(outputDir.getAbsolutePath());
    config.setSegmentName(SEGMENT_NAME);
    GenericRow row = new GenericRow();
    row.putValue("colA", "100");
    List<GenericRow> rows = List.of(row);

    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, new GenericRowRecordReader(rows));
    driver.build();
    File segmentTar = new File(SEGMENT_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_GZ_FILE_EXTENSION);
    TarCompressionUtils.createCompressedTarFile(new File(outputDir, SEGMENT_NAME),
        new File(SEGMENT_DIR, SEGMENT_NAME + TarCompressionUtils.TAR_GZ_FILE_EXTENSION));
    FileUtils.deleteQuietly(outputDir);
    return segmentTar;
  }

  private void checkSegmentZkMetadata(String segmentName, long crc, long creationTime) {
    SegmentZKMetadata segmentZKMetadata = _resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, segmentName);
    assertNotNull(segmentZKMetadata);
    assertEquals(segmentZKMetadata.getCrc(), crc);
    assertEquals(segmentZKMetadata.getCreationTime(), creationTime);
    long pushTime = segmentZKMetadata.getPushTime();
    assertTrue(pushTime > 0);
    assertEquals(segmentZKMetadata.getRefreshTime(), Long.MIN_VALUE);
    assertEquals(segmentZKMetadata.getDownloadUrl(), "downloadUrl");
    assertEquals(segmentZKMetadata.getCrypterName(), "crypter");
    assertEquals(segmentZKMetadata.getSegmentUploadStartTime(), -1);
    assertEquals(segmentZKMetadata.getSizeInBytes(), 10);
  }

  @Test
  public void testMetadataUploadType()
      throws Exception {
    String segmentName = "metadataTest";
    FileUtils.deleteQuietly(TEMP_DIR);
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));

    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn(segmentName);
    when(segmentMetadata.getCrc()).thenReturn(12345L);
    when(segmentMetadata.getDataCrc()).thenReturn(432L);
    when(segmentMetadata.getIndexCreationTime()).thenReturn(123L);
    HttpHeaders httpHeaders = mock(HttpHeaders.class);

    File segmentTar = generateSegment();
    String sourceDownloadURIStr = segmentTar.toURI().toString();
    File segmentFile = new File("metadataOnly");

    // with finalSegmentLocation not null
    File finalSegmentLocation = new File(DATA_DIR, segmentName);
    Assert.assertFalse(finalSegmentLocation.exists());
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, segmentMetadata, FileUploadType.METADATA,
        finalSegmentLocation.toURI(), segmentFile, sourceDownloadURIStr, "downloadUrl", "crypter", 10, true, true,
        httpHeaders);
    Assert.assertTrue(finalSegmentLocation.exists());
    Assert.assertTrue(segmentTar.exists());
    checkSegmentZkMetadata(segmentName, 12345L, 123L);

    _resourceManager.deleteSegment(OFFLINE_TABLE_NAME, segmentName);
    // Wait for the segment Zk entry to be deleted.
    TestUtils.waitForCondition(aVoid -> {
      SegmentZKMetadata segmentZKMetadata = _resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, segmentName);
      return segmentZKMetadata == null;
    }, 30_000L, "Failed to delete segmentZkMetadata.");

    FileUtils.deleteQuietly(DATA_DIR);
    // with finalSegmentLocation null
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, segmentMetadata, FileUploadType.METADATA, null,
        segmentFile, sourceDownloadURIStr, "downloadUrl", "crypter", 10, true, true, httpHeaders);
    Assert.assertFalse(finalSegmentLocation.exists());
    Assert.assertTrue(segmentTar.exists());
    checkSegmentZkMetadata(segmentName, 12345L, 123L);
  }

  @Test
  public void testCompleteSegmentOperations()
      throws Exception {
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));

    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn(SEGMENT_NAME);
    when(segmentMetadata.getCrc()).thenReturn(12345L);
    when(segmentMetadata.getDataCrc()).thenReturn(432L);
    when(segmentMetadata.getIndexCreationTime()).thenReturn(123L);
    HttpHeaders httpHeaders = mock(HttpHeaders.class);

    // Test if Zk segment metadata is removed if exception is thrown when moving segment to final location.
    try {
      // Create mock finalSegmentLocationURI and segmentFile.
      URI finalSegmentLocationURI =
          URIUtils.getUri("mockPath", OFFLINE_TABLE_NAME, URIUtils.encode(segmentMetadata.getName()));
      File segmentFile = new File(new File("foo/bar"), "mockChild");
      zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT,
          finalSegmentLocationURI, segmentFile, "downloadUrl", "downloadUrl", "crypter", 10, true, true, httpHeaders);
      fail();
    } catch (Exception e) {
      // Expected
    }

    // Wait for the segment Zk entry to be deleted.
    TestUtils.waitForCondition(aVoid -> {
      SegmentZKMetadata segmentZKMetadata = _resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, SEGMENT_NAME);
      return segmentZKMetadata == null;
    }, 30_000L, "Failed to delete segmentZkMetadata.");

    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
        "downloadUrl", "downloadUrl", "crypter", 10, true, true, httpHeaders);
    SegmentZKMetadata segmentZKMetadata = _resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, SEGMENT_NAME);
    assertNotNull(segmentZKMetadata);
    assertEquals(segmentZKMetadata.getCrc(), 12345L);
    assertEquals(segmentZKMetadata.getCreationTime(), 123L);
    long pushTime = segmentZKMetadata.getPushTime();
    assertTrue(pushTime > 0);
    assertEquals(segmentZKMetadata.getRefreshTime(), Long.MIN_VALUE);
    assertEquals(segmentZKMetadata.getDownloadUrl(), "downloadUrl");
    assertEquals(segmentZKMetadata.getCrypterName(), "crypter");
    assertEquals(segmentZKMetadata.getSegmentUploadStartTime(), -1);
    assertEquals(segmentZKMetadata.getSizeInBytes(), 10);

    // Test if the same segment can be uploaded when the previous upload failed after segment ZK metadata is created but
    // before segment is assigned to the ideal state
    // Manually remove the segment from the ideal state
    IdealState idealState = _resourceManager.getTableIdealState(OFFLINE_TABLE_NAME);
    assertNotNull(idealState);
    idealState.getRecord().getMapFields().remove(SEGMENT_NAME);
    _resourceManager.getHelixAdmin()
        .setResourceIdealState(_resourceManager.getHelixClusterName(), OFFLINE_TABLE_NAME, idealState);
    // The segment should be uploaded as a new segment (push time should change, and refresh time shouldn't be set)
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
        "downloadUrl", "downloadUrl", "crypter", 10, true, true, httpHeaders);
    segmentZKMetadata = _resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, SEGMENT_NAME);
    assertNotNull(segmentZKMetadata);
    assertEquals(segmentZKMetadata.getCrc(), 12345L);
    assertEquals(segmentZKMetadata.getCreationTime(), 123L);
    assertTrue(segmentZKMetadata.getPushTime() > pushTime);
    pushTime = segmentZKMetadata.getPushTime();
    assertTrue(pushTime > 0);
    assertEquals(segmentZKMetadata.getRefreshTime(), Long.MIN_VALUE);
    assertEquals(segmentZKMetadata.getDownloadUrl(), "downloadUrl");
    assertEquals(segmentZKMetadata.getCrypterName(), "crypter");
    assertEquals(segmentZKMetadata.getSegmentUploadStartTime(), -1);
    assertEquals(segmentZKMetadata.getSizeInBytes(), 10);

    // Upload the same segment with allowRefresh = false. Validate that an exception is thrown.
    try {
      zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
          "otherDownloadUrl", "otherDownloadUrl", "otherCrypter", 10, true, false, httpHeaders);
      fail();
    } catch (Exception e) {
      // Expected
    }

    // Refresh the segment with unmatched IF_MATCH field
    when(httpHeaders.getHeaderString(HttpHeaders.IF_MATCH)).thenReturn("123");
    try {
      zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
          "otherDownloadUrl", "otherDownloadUrl", "otherCrypter", 10, true, true, httpHeaders);
      fail();
    } catch (Exception e) {
      // Expected
    }

    // Refresh the segment with the same segment (same CRC) with matched IF_MATCH field but different creation time,
    // downloadURL and crypter
    when(httpHeaders.getHeaderString(HttpHeaders.IF_MATCH)).thenReturn("12345");
    when(segmentMetadata.getIndexCreationTime()).thenReturn(456L);
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
        "otherDownloadUrl", "otherDownloadUrl", "otherCrypter", 10, true, true, httpHeaders);

    segmentZKMetadata = _resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, SEGMENT_NAME);
    assertNotNull(segmentZKMetadata);
    assertEquals(segmentZKMetadata.getCrc(), 12345L);
    // Push time should not change
    assertEquals(segmentZKMetadata.getPushTime(), pushTime);
    // Creation time and refresh time should change
    assertEquals(segmentZKMetadata.getCreationTime(), 456L);
    long refreshTime = segmentZKMetadata.getRefreshTime();
    assertTrue(refreshTime > 0);
    // Download URL should change. Refer: https://github.com/apache/pinot/issues/11535
    assertEquals(segmentZKMetadata.getDownloadUrl(), "otherDownloadUrl");
    // crypter should not be changed
    assertEquals(segmentZKMetadata.getCrypterName(), "crypter");
    assertEquals(segmentZKMetadata.getSegmentUploadStartTime(), -1);
    assertEquals(segmentZKMetadata.getSizeInBytes(), 10);

    // Refresh the segment with a different segment (different CRC)
    when(segmentMetadata.getCrc()).thenReturn(23456L);
    when(segmentMetadata.getIndexCreationTime()).thenReturn(789L);
    // Add a tiny sleep to guarantee that refresh time is different from the previous round
    Thread.sleep(10);
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
        "otherDownloadUrl", "otherDownloadUrl", "otherCrypter", 100, true, true, httpHeaders);

    segmentZKMetadata = _resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, SEGMENT_NAME);
    assertNotNull(segmentZKMetadata);
    assertEquals(segmentZKMetadata.getCrc(), 23456L);
    // Push time should not change
    assertEquals(segmentZKMetadata.getPushTime(), pushTime);
    // Creation time, refresh time, downloadUrl and crypter should change
    assertEquals(segmentZKMetadata.getCreationTime(), 789L);
    assertTrue(segmentZKMetadata.getRefreshTime() > refreshTime);
    assertEquals(segmentZKMetadata.getDownloadUrl(), "otherDownloadUrl");
    assertEquals(segmentZKMetadata.getCrypterName(), "otherCrypter");
    assertEquals(segmentZKMetadata.getSizeInBytes(), 100);
  }

  @Test
  public void testPushToRealtimeTable()
      throws Exception {
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));

    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn(SEGMENT_NAME);
    when(segmentMetadata.getCrc()).thenReturn(12345L);
    when(segmentMetadata.getDataCrc()).thenReturn(432L);
    zkOperator.completeSegmentOperations(REALTIME_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
        "downloadUrl", "downloadUrl", null, 10, true, true, mock(HttpHeaders.class));

    SegmentZKMetadata segmentZKMetadata = _resourceManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, SEGMENT_NAME);
    assertNotNull(segmentZKMetadata);
    assertEquals(segmentZKMetadata.getStatus(), Status.UPLOADED);
    assertNull(segmentMetadata.getStartOffset());
    assertNull(segmentMetadata.getEndOffset());

    // Uploading a segment with LLC segment name but without start/end offset should fail
    when(segmentMetadata.getName()).thenReturn(LLC_SEGMENT_NAME);
    when(segmentMetadata.getCrc()).thenReturn(23456L);
    try {
      zkOperator.completeSegmentOperations(REALTIME_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
          "downloadUrl", "downloadUrl", null, 10, true, true, mock(HttpHeaders.class));
      fail();
    } catch (ControllerApplicationException e) {
      assertEquals(e.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    }
    assertNull(_resourceManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, LLC_SEGMENT_NAME));

    // Uploading a segment with LLC segment name and start/end offset should success
    when(segmentMetadata.getStartOffset()).thenReturn("0");
    when(segmentMetadata.getEndOffset()).thenReturn("1234");
    zkOperator.completeSegmentOperations(REALTIME_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
        "downloadUrl", "downloadUrl", null, 10, true, true, mock(HttpHeaders.class));

    segmentZKMetadata = _resourceManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, LLC_SEGMENT_NAME);
    assertNotNull(segmentZKMetadata);
    assertEquals(segmentZKMetadata.getStatus(), Status.UPLOADED);
    assertEquals(segmentZKMetadata.getStartOffset(), "0");
    assertEquals(segmentZKMetadata.getEndOffset(), "1234");

    // Refreshing a segment with LLC segment name but without start/end offset should success
    when(segmentMetadata.getCrc()).thenReturn(34567L);
    when(segmentMetadata.getStartOffset()).thenReturn(null);
    when(segmentMetadata.getEndOffset()).thenReturn(null);
    zkOperator.completeSegmentOperations(REALTIME_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
        "downloadUrl", "downloadUrl", null, 10, true, true, mock(HttpHeaders.class));

    segmentZKMetadata = _resourceManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, LLC_SEGMENT_NAME);
    assertNotNull(segmentZKMetadata);
    assertEquals(segmentZKMetadata.getStatus(), Status.UPLOADED);
    assertEquals(segmentZKMetadata.getStartOffset(), "0");
    assertEquals(segmentZKMetadata.getEndOffset(), "1234");

    // Refreshing a segment with LLC segment name and start/end offset should override the offsets
    when(segmentMetadata.getCrc()).thenReturn(45678L);
    when(segmentMetadata.getStartOffset()).thenReturn("1234");
    when(segmentMetadata.getEndOffset()).thenReturn("2345");
    zkOperator.completeSegmentOperations(REALTIME_TABLE_CONFIG, segmentMetadata, FileUploadType.SEGMENT, null, null,
        "downloadUrl", "downloadUrl", null, 10, true, true, mock(HttpHeaders.class));

    segmentZKMetadata = _resourceManager.getSegmentZKMetadata(REALTIME_TABLE_NAME, LLC_SEGMENT_NAME);
    assertNotNull(segmentZKMetadata);
    assertEquals(segmentZKMetadata.getStatus(), Status.UPLOADED);
    assertEquals(segmentZKMetadata.getStartOffset(), "1234");
    assertEquals(segmentZKMetadata.getEndOffset(), "2345");
  }

  @Test
  public void testRefreshWithTarDeletesStaleMetadataTar()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    File tableDir = new File(DATA_DIR, OFFLINE_TABLE_NAME);
    String segmentName = "sidecarRefreshSegment";
    File finalSegmentFile = new File(tableDir, segmentName);
    File sidecar = new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    FileUtils.write(sidecar, "stale metadata", "UTF-8");
    File newSegmentFile = new File(TEMP_DIR, "newSegmentTar");
    FileUtils.write(newSegmentFile, "new segment bytes", "UTF-8");
    URI finalLocation = finalSegmentFile.toURI();

    SegmentMetadata first = mockSegmentMetadata(segmentName, 1L);
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, first, FileUploadType.SEGMENT, finalLocation,
        newSegmentFile, "downloadUrl", "downloadUrl", "crypter", 10, true, true, httpHeaders);
    // A first push has no previous segment, so nothing is invalidated.
    assertTrue(sidecar.exists());

    FileUtils.write(newSegmentFile, "different segment bytes", "UTF-8");
    SegmentMetadata refreshed = mockSegmentMetadata(segmentName, 2L);
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, refreshed, FileUploadType.SEGMENT, finalLocation,
        newSegmentFile, "downloadUrl", "downloadUrl", "crypter", 10, true, true, httpHeaders);

    assertFalse(sidecar.exists());
    assertEquals(FileUtils.readFileToString(finalSegmentFile, "UTF-8"), "different segment bytes");
  }

  @Test
  public void testRefreshWithMetadataPushKeepsSidecarGeneratedByTheSameJob()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    File tableDir = new File(DATA_DIR, OFFLINE_TABLE_NAME);
    String segmentName = "sidecarMetadataPushSameJobSegment";
    // The batch job staged the segment tar and its fresh sidecar next to each other in the table dir.
    File sourceTar = new File(tableDir, segmentName + ".tar.gz");
    FileUtils.write(sourceTar, "segment bytes", "UTF-8");
    File sidecar = new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    FileUtils.write(sidecar, "current metadata", "UTF-8");
    URI finalLocation = new File(tableDir, segmentName).toURI();

    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 1L),
        FileUploadType.METADATA, finalLocation, null, sourceTar.toURI().toString(), finalLocation.toString(),
        "crypter", 10, true, true, httpHeaders);
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 2L),
        FileUploadType.METADATA, finalLocation, null, sourceTar.toURI().toString(), finalLocation.toString(),
        "crypter", 10, true, true, httpHeaders);

    assertEquals(FileUtils.readFileToString(sidecar, "UTF-8"), "current metadata");
    assertEquals(FileUtils.readFileToString(new File(tableDir, segmentName), "UTF-8"), "segment bytes");
  }

  @Test
  public void testRefreshWithMetadataPushKeepsSameJobSidecarWhenDataDirHasATrailingSlash()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    File tableDir = new File(DATA_DIR, OFFLINE_TABLE_NAME);
    String segmentName = "sidecarMetadataPushSameJobTrailingSlashSegment";
    File sourceTar = new File(tableDir, segmentName + ".tar.gz");
    FileUtils.write(sourceTar, "segment bytes", "UTF-8");
    File sidecar = new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    FileUtils.write(sidecar, "current metadata", "UTF-8");
    // A data dir configured with a trailing slash puts an empty part in the path the controller builds.
    URI finalLocation = URI.create("file:" + tableDir.getAbsolutePath() + "//" + segmentName);

    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 1L),
        FileUploadType.METADATA, finalLocation, null, sourceTar.toURI().toString(), finalLocation.toString(),
        "crypter", 10, true, true, httpHeaders);
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 2L),
        FileUploadType.METADATA, finalLocation, null, sourceTar.toURI().toString(), finalLocation.toString(),
        "crypter", 10, true, true, httpHeaders);

    assertEquals(FileUtils.readFileToString(sidecar, "UTF-8"), "current metadata");
  }

  @Test
  public void testRefreshWithMetadataPushDeletesStaleSidecarWhenSourceIsElsewhere()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    File tableDir = new File(DATA_DIR, OFFLINE_TABLE_NAME);
    String segmentName = "sidecarMetadataPushOtherDirSegment";
    File sourceTar = new File(TEMP_DIR, segmentName + ".tar.gz");
    FileUtils.write(sourceTar, "segment bytes", "UTF-8");
    // Left by a previous build of the segment at the final location.
    File sidecar = new File(tableDir, segmentName + Constants.METADATA_TAR_GZ_FILE_EXT);
    FileUtils.write(sidecar, "stale metadata", "UTF-8");
    URI finalLocation = new File(tableDir, segmentName).toURI();

    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 1L),
        FileUploadType.METADATA, finalLocation, null, sourceTar.toURI().toString(), finalLocation.toString(),
        "crypter", 10, true, true, httpHeaders);
    // A first push has no previous segment, so nothing is invalidated.
    assertTrue(sidecar.exists());

    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 2L),
        FileUploadType.METADATA, finalLocation, null, sourceTar.toURI().toString(), finalLocation.toString(),
        "crypter", 10, true, true, httpHeaders);

    assertFalse(sidecar.exists());
  }

  @Test
  public void testRefreshWithCopyKeepsTheTarGzNameOfTheSegmentFile()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    File tableDir = new File(DATA_DIR, OFFLINE_TABLE_NAME);
    String segmentName = "tarGzNamedSegment";
    // A METADATA push without a copy leaves the segment at <segment>.tar.gz and records that URL.
    File tarGzSegmentFile = new File(tableDir, segmentName + ".tar.gz");
    FileUtils.write(tarGzSegmentFile, "old segment bytes", "UTF-8");
    String tarGzDownloadUrl = tarGzSegmentFile.toURI().toString();
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 1L),
        FileUploadType.METADATA, null, null, tarGzDownloadUrl, tarGzDownloadUrl, "crypter", 10, true, true,
        httpHeaders);

    // A same-name refresh stages its tar under another name and asks the controller to copy it into place.
    File stagedTar = new File(tableDir, segmentName + ".task1.tar.gz");
    FileUtils.write(stagedTar, "new segment bytes", "UTF-8");
    File plainSegmentFile = new File(tableDir, segmentName);
    URI plainLocation = plainSegmentFile.toURI();
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 2L),
        FileUploadType.METADATA, plainLocation, null, stagedTar.toURI().toString(), plainLocation.toString(),
        "crypter", 10, true, true, httpHeaders);

    assertEquals(FileUtils.readFileToString(tarGzSegmentFile, "UTF-8"), "new segment bytes");
    assertFalse(plainSegmentFile.exists());
    SegmentZKMetadata segmentZKMetadata = _resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, segmentName);
    assertEquals(segmentZKMetadata.getDownloadUrl(), tarGzDownloadUrl);
    assertEquals(segmentZKMetadata.getCrc(), 2L);
  }

  @Test
  public void testRefreshWithCopyKeepsTheTarGzNameWhenDataDirHasATrailingSlash()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    File tableDir = new File(DATA_DIR, OFFLINE_TABLE_NAME);
    String segmentName = "tarGzNamedSegmentTrailingSlash";
    File tarGzSegmentFile = new File(tableDir, segmentName + ".tar.gz");
    FileUtils.write(tarGzSegmentFile, "old segment bytes", "UTF-8");
    String tarGzDownloadUrl = tarGzSegmentFile.toURI().toString();
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 1L),
        FileUploadType.METADATA, null, null, tarGzDownloadUrl, tarGzDownloadUrl, "crypter", 10, true, true,
        httpHeaders);

    File stagedTar = new File(tableDir, segmentName + ".task1.tar.gz");
    FileUtils.write(stagedTar, "new segment bytes", "UTF-8");
    // A data dir configured with a trailing slash puts an empty part in the path the controller builds.
    URI plainLocation = URI.create("file:" + tableDir.getAbsolutePath() + "//" + segmentName);
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 2L),
        FileUploadType.METADATA, plainLocation, null, stagedTar.toURI().toString(), plainLocation.toString(),
        "crypter", 10, true, true, httpHeaders);

    assertEquals(FileUtils.readFileToString(tarGzSegmentFile, "UTF-8"), "new segment bytes");
    assertFalse(new File(tableDir, segmentName).exists());
    assertEquals(_resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, segmentName).getDownloadUrl(),
        tarGzDownloadUrl);
  }

  /// A job that rewrites the segment's .tar.gz file in place and asks for a copy has nothing to copy.
  @Test
  public void testRefreshWithCopyFromTheLiveTarGzFileLeavesItInPlace()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    File tableDir = new File(DATA_DIR, OFFLINE_TABLE_NAME);
    String segmentName = "tarGzNamedSegmentRewrittenInPlace";
    File tarGzSegmentFile = new File(tableDir, segmentName + ".tar.gz");
    FileUtils.write(tarGzSegmentFile, "old segment bytes", "UTF-8");
    String tarGzDownloadUrl = tarGzSegmentFile.toURI().toString();
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 1L),
        FileUploadType.METADATA, null, null, tarGzDownloadUrl, tarGzDownloadUrl, "crypter", 10, true, true,
        httpHeaders);

    FileUtils.write(tarGzSegmentFile, "new segment bytes", "UTF-8");
    URI plainLocation = URI.create("file:" + tableDir.getAbsolutePath() + "//" + segmentName);
    String sourceWithEmptyPart = "file:" + tableDir.getAbsolutePath() + "//" + segmentName + ".tar.gz";
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 2L),
        FileUploadType.METADATA, plainLocation, null, sourceWithEmptyPart, plainLocation.toString(), "crypter", 10,
        true, true, httpHeaders);

    assertEquals(FileUtils.readFileToString(tarGzSegmentFile, "UTF-8"), "new segment bytes");
    assertFalse(new File(tableDir, segmentName).exists());
    assertEquals(_resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, segmentName).getDownloadUrl(),
        tarGzDownloadUrl);
  }

  /// The state a controller without this change leaves: the plain file is live and the old .tar.gz file sits next
  /// to it. A refresh keeps using the plain file, as before.
  @Test
  public void testRefreshWithCopyKeepsThePlainNameWhenTheDownloadUrlIsPlain()
      throws Exception {
    PinotFSFactory.init(new PinotConfiguration());
    ZKOperator zkOperator = new ZKOperator(_resourceManager, mock(ControllerConf.class), mock(ControllerMetrics.class));
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    File tableDir = new File(DATA_DIR, OFFLINE_TABLE_NAME);
    String segmentName = "plainNamedSegmentWithOldTarGz";
    File plainSegmentFile = new File(tableDir, segmentName);
    File oldTarGzFile = new File(tableDir, segmentName + ".tar.gz");
    FileUtils.write(oldTarGzFile, "left behind", "UTF-8");
    File stagedTar = new File(tableDir, segmentName + ".task1.tar.gz");
    FileUtils.write(stagedTar, "first bytes", "UTF-8");
    URI plainLocation = plainSegmentFile.toURI();
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 1L),
        FileUploadType.METADATA, plainLocation, null, stagedTar.toURI().toString(), plainLocation.toString(),
        "crypter", 10, true, true, httpHeaders);

    FileUtils.write(stagedTar, "new segment bytes", "UTF-8");
    zkOperator.completeSegmentOperations(OFFLINE_TABLE_CONFIG, mockSegmentMetadata(segmentName, 2L),
        FileUploadType.METADATA, plainLocation, null, stagedTar.toURI().toString(), plainLocation.toString(),
        "crypter", 10, true, true, httpHeaders);

    assertEquals(FileUtils.readFileToString(plainSegmentFile, "UTF-8"), "new segment bytes");
    assertEquals(FileUtils.readFileToString(oldTarGzFile, "UTF-8"), "left behind");
    assertEquals(_resourceManager.getSegmentZKMetadata(OFFLINE_TABLE_NAME, segmentName).getDownloadUrl(),
        plainLocation.toString());
  }

  private SegmentMetadata mockSegmentMetadata(String segmentName, long crc) {
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn(segmentName);
    when(segmentMetadata.getCrc()).thenReturn(crc);
    when(segmentMetadata.getDataCrc()).thenReturn(crc);
    when(segmentMetadata.getIndexCreationTime()).thenReturn(123L);
    return segmentMetadata;
  }

  @AfterClass
  public void tearDown() {
    FileUtils.deleteQuietly(TEMP_DIR);
    TEST_INSTANCE.cleanup();
  }
}
