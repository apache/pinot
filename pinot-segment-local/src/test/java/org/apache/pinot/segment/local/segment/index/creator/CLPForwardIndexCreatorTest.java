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
package org.apache.pinot.segment.local.segment.index.creator;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.PinotBuffersAfterMethodCheckRule;
import org.apache.pinot.segment.local.segment.creator.impl.fwd.CLPForwardIndexCreatorV1;
import org.apache.pinot.segment.local.segment.creator.impl.stats.StringColumnPreIndexStatsCollector;
import org.apache.pinot.segment.local.segment.index.readers.forward.CLPForwardIndexReaderV1;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.IndexingConfig;
import org.apache.pinot.spi.config.table.SegmentsValidationAndRetentionConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableCustomConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.TenantConfig;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.util.TestUtils;
import org.mockito.MockedStatic;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;


public class CLPForwardIndexCreatorTest implements PinotBuffersAfterMethodCheckRule {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "CLPForwardIndexCreatorTest");

  @BeforeClass
  public void setUp()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(TEMP_DIR);
  }

  @Test
  public void testCLPWriter()
      throws Exception {
    List<String> logLines = new ArrayList<>();
    logLines.add(
        "2023/10/26 00:03:10.168 INFO [PropertyCache] [HelixController-pipeline-default-pinot-(4a02a32c_DEFAULT)] "
            + "Event pinot::DEFAULT::4a02a32c_DEFAULT : Refreshed 35 property LiveInstance took 5 ms. Selective: true");
    logLines.add(
        "2023/10/26 00:03:10.169 INFO [PropertyCache] [HelixController-pipeline-default-pinot-(4a02a32d_DEFAULT)] "
            + "Event pinot::DEFAULT::4a02a32d_DEFAULT : Refreshed 81 property LiveInstance took 4 ms. Selective: true");
    logLines.add(
        "2023/10/27 16:35:10.470 INFO [ControllerResponseFilter] [grizzly-http-server-2] Handled request from 0.0"
            + ".0.0 GET https://0.0.0.0:8443/health?checkType=liveness, content-type null status code 200 OK");
    logLines.add(
        "2023/10/27 16:35:10.607 INFO [ControllerResponseFilter] [grizzly-http-server-6] Handled request from 0.0"
            + ".0.0 GET https://pinot-pinot-broker-headless.managed.svc.cluster.local:8093/tables, content-type "
            + "application/json status code 200 OK");
    logLines.add("2023/10/27 16:35:11.001 INFO Received caf\u00e9 event from \u6771\u4eac");
    logLines.add("null");

    StringColumnPreIndexStatsCollector statsCollector = createStatsCollector(logLines);
    long expectedRawBytes = logLines.stream()
        .mapToLong(logLine -> logLine.getBytes(StandardCharsets.UTF_8).length)
        .sum();

    File indexFile = new File(TEMP_DIR, "column1" + V1Constants.Indexes.RAW_SV_FORWARD_INDEX_FILE_EXTENSION);
    try (CLPForwardIndexCreatorV1 clpForwardIndexCreatorV1 =
        new CLPForwardIndexCreatorV1(TEMP_DIR, "column1", logLines.size(), statsCollector)) {
      clpForwardIndexCreatorV1.enableRawForwardIndexUncompressedValueSizeTracking();
      for (String logLine : logLines) {
        clpForwardIndexCreatorV1.putString(logLine);
      }
      Assert.assertEquals(clpForwardIndexCreatorV1.getRawForwardIndexUncompressedValueSizeInBytes(), expectedRawBytes,
          "CLP V1 should report the exact original UTF-8 message bytes");
      clpForwardIndexCreatorV1.seal();
    }

    try (PinotDataBuffer pinotDataBuffer = PinotDataBuffer.mapReadOnlyBigEndianFile(indexFile)) {
      CLPForwardIndexReaderV1 clpForwardIndexReaderV1 = new CLPForwardIndexReaderV1(pinotDataBuffer, logLines.size());
      for (int i = 0; i < logLines.size(); i++) {
        Assert.assertEquals(clpForwardIndexReaderV1.getString(i, clpForwardIndexReaderV1.createContext()),
            logLines.get(i));
      }
    }
  }

  @Test
  public void testCompressionStatsDisabledReturnsUnavailable()
      throws Exception {
    List<String> logLines = List.of("plain message", "caf\u00e9 event from \u6771\u4eac");
    StringColumnPreIndexStatsCollector statsCollector = createStatsCollector(logLines);
    try (CLPForwardIndexCreatorV1 creator =
        new CLPForwardIndexCreatorV1(TEMP_DIR, "column1", logLines.size(), statsCollector)) {
      for (String logLine : logLines) {
        creator.putString(logLine);
      }
      Assert.assertEquals(creator.getRawForwardIndexUncompressedValueSizeInBytes(), -1L,
          "CLP V1 should return the unavailable sentinel when tracking is disabled");
      creator.seal();
    }
  }

  /// The intermediate files live under the segment directory, so a failure to delete them must fail the build instead
  /// of leaving them to be included in the segment.
  @Test
  public void testCloseFailsWhenIntermediateFilesCannotBeDeleted()
      throws Exception {
    List<String> logLines = List.of("plain message", "caf\u00e9 event from \u6771\u4eac");
    StringColumnPreIndexStatsCollector statsCollector = createStatsCollector(logLines);
    File intermediateFilesDir =
        new File(TEMP_DIR, "column1" + V1Constants.Indexes.RAW_SV_FORWARD_INDEX_FILE_EXTENSION + ".clp.tmp");
    CLPForwardIndexCreatorV1 creator = new CLPForwardIndexCreatorV1(TEMP_DIR, "column1", logLines.size(),
        statsCollector);
    for (String logLine : logLines) {
      creator.putString(logLine);
    }
    creator.seal();
    Assert.assertTrue(intermediateFilesDir.isDirectory());

    try (MockedStatic<FileUtils> fileUtils = mockStatic(FileUtils.class, CALLS_REAL_METHODS)) {
      fileUtils.when(() -> FileUtils.deleteDirectory(intermediateFilesDir)).thenThrow(new IOException("delete failed"));
      IOException e = Assert.expectThrows(IOException.class, creator::close);
      Assert.assertEquals(e.getMessage(), "delete failed");
    }
    FileUtils.deleteDirectory(intermediateFilesDir);
  }

  private static StringColumnPreIndexStatsCollector createStatsCollector(List<String> logLines) {
    Schema schema = new Schema();
    schema.addField(new DimensionFieldSpec("column1", FieldSpec.DataType.STRING, true));
    TableConfig tableConfig =
        new TableConfig("mytable", TableType.REALTIME.name(), new SegmentsValidationAndRetentionConfig(),
            new TenantConfig(null, null, null), new IndexingConfig(), new TableCustomConfig(null), null, null, null,
            null, null, null, null, null, null, null, null, false, null, null, null, null);
    tableConfig.setFieldConfigList(List.of(new FieldConfig("column1", FieldConfig.EncodingType.RAW, List.of(),
        FieldConfig.CompressionCodec.CLP, Map.of())));
    StatsCollectorConfig statsCollectorConfig = new StatsCollectorConfig(tableConfig, schema, null);
    StringColumnPreIndexStatsCollector statsCollector =
        new StringColumnPreIndexStatsCollector("column1", statsCollectorConfig);
    for (String logLine : logLines) {
      statsCollector.collect(logLine);
    }
    statsCollector.seal();
    return statsCollector;
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    FileUtils.deleteDirectory(TEMP_DIR);
  }
}
