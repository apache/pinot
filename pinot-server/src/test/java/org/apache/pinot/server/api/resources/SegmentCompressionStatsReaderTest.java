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
package org.apache.pinot.server.api.resources;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.ws.rs.WebApplicationException;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.restlet.resources.ColumnCompressionStatsContribution;
import org.apache.pinot.common.restlet.resources.SegmentCompressionStatsContribution;
import org.apache.pinot.common.restlet.resources.ServerCompressionStatsResponse;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.compression.ChunkCompressionType;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


/// Tests server-side compression metadata coverage semantics.
public class SegmentCompressionStatsReaderTest {
  @Test
  public void testEmptySegmentHasCompleteZeroByteStats() {
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn("empty");
    when(segmentMetadata.getColumnMetadataMap()).thenReturn(new TreeMap<>());

    assertCompleteZeroByteStats(SegmentCompressionStatsReader.read(segmentMetadata, true));
  }

  @Test
  public void testSegmentWithAllForwardIndexesDisabledHasCompleteZeroByteStats() {
    ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
    when(columnMetadata.getIndexSizeFor(StandardIndexes.forward())).thenReturn(-1L);
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn("forwardDisabled");
    TreeMap<String, ColumnMetadata> columnMetadataMap = new TreeMap<>();
    columnMetadataMap.put("column", columnMetadata);
    when(segmentMetadata.getColumnMetadataMap()).thenReturn(columnMetadataMap);

    assertCompleteZeroByteStats(SegmentCompressionStatsReader.read(segmentMetadata, false));
  }

  @Test
  public void testV1SegmentUsesSidecarIndexFileSizes()
      throws Exception {
    File outputDir = Files.createTempDirectory("SegmentCompressionStatsReaderTest").toFile();
    String segmentName = "trackedV1";
    try {
      Schema schema = new Schema.SchemaBuilder().setSchemaName("trackedV1")
          .addSingleValueDimension("value", DataType.STRING)
          .build();
      TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("trackedV1")
          .setNoDictionaryColumns(List.of("value"))
          .setFieldConfigList(List.of(new FieldConfig("value", FieldConfig.EncodingType.RAW, List.of(),
              FieldConfig.CompressionCodec.LZ4, null)))
          .setCompressionStatsEnabled(true)
          .build();
      SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
      config.setOutDir(outputDir.getAbsolutePath());
      config.setSegmentName(segmentName);
      config.setSegmentVersion(SegmentVersion.v1);
      List<GenericRow> rows = new ArrayList<>();
      for (int i = 0; i < 10; i++) {
        GenericRow row = new GenericRow();
        row.putValue("value", "value-" + i);
        rows.add(row);
      }
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
      driver.build();

      SegmentMetadata metadata = new SegmentMetadataImpl(new File(outputDir, segmentName));
      SegmentCompressionStatsContribution contribution = SegmentCompressionStatsReader.read(metadata, true);
      assertThat(contribution.isComplete()).isTrue();
      assertThat(contribution.getUncompressedValueSizeInBytes()).isPositive();
      assertThat(contribution.getForwardIndexAndDictionaryStorageSizeInBytes()).isPositive();
      assertThat(contribution.getColumnCompressionStats().get("value").getEncodingBreakdown().get(0)
          .getChunkCompressionType())
          .isEqualTo(ChunkCompressionType.LZ4);
    } finally {
      FileUtils.deleteQuietly(outputDir);
    }
  }

  @Test
  public void testRawCodecPipelineWithoutLegacyCompressionTypeIsComplete() {
    ColumnMetadata columnMetadata = mock(ColumnMetadata.class);
    when(columnMetadata.getColumnName()).thenReturn("value");
    when(columnMetadata.getIndexSizeFor(StandardIndexes.forward())).thenReturn(20L);
    when(columnMetadata.getForwardIndexEncoding()).thenReturn(FieldConfig.EncodingType.RAW);
    when(columnMetadata.getRawForwardIndexUncompressedValueSizeInBytes()).thenReturn(80L);
    when(columnMetadata.getRawForwardIndexChunkCompressionType()).thenReturn(null);

    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn("v7");
    when(segmentMetadata.getColumnMetadataMap()).thenReturn(new TreeMap<>(Map.of("value", columnMetadata)));

    SegmentCompressionStatsContribution contribution = SegmentCompressionStatsReader.read(segmentMetadata, true);
    assertThat(contribution.isComplete()).isTrue();
    assertThat(contribution.getUncompressedValueSizeInBytes()).isEqualTo(80L);
    assertThat(contribution.getForwardIndexAndDictionaryStorageSizeInBytes()).isEqualTo(20L);
    ColumnCompressionStatsContribution.EncodingContribution encoding =
        contribution.getColumnCompressionStats().get("value").getEncodingBreakdown().get(0);
    assertThat(encoding.getEncoding()).isEqualTo(FieldConfig.EncodingType.RAW);
    assertThat(encoding.getChunkCompressionType()).isNull();
  }

  @Test
  public void testV7SegmentCreationPersistsAndReportsCompressionStats()
      throws Exception {
    File outputDir = Files.createTempDirectory("SegmentCompressionStatsReaderV7Test").toFile();
    String segmentName = "trackedV7";
    try {
      Schema schema = new Schema.SchemaBuilder().setSchemaName(segmentName)
          .addSingleValueDimension("value", DataType.INT)
          .build();
      ObjectNode forward = JsonUtils.newObjectNode();
      forward.put("codecSpec", "DELTA,LZ4");
      ObjectNode indexes = JsonUtils.newObjectNode();
      indexes.set("forward", forward);
      FieldConfig fieldConfig = new FieldConfig.Builder("value")
          .withEncodingType(FieldConfig.EncodingType.RAW)
          .withIndexes(indexes)
          .build();
      TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(segmentName)
          .setFieldConfigList(List.of(fieldConfig))
          .setCompressionStatsEnabled(true)
          .build();
      SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
      config.setOutDir(outputDir.getAbsolutePath());
      config.setSegmentName(segmentName);
      List<GenericRow> rows = new ArrayList<>();
      for (int i = 0; i < 10; i++) {
        GenericRow row = new GenericRow();
        row.putValue("value", i);
        rows.add(row);
      }
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(rows));
      driver.build();

      SegmentMetadata metadata = new SegmentMetadataImpl(new File(outputDir, segmentName));
      ColumnMetadata columnMetadata = metadata.getColumnMetadataFor("value");
      assertThat(columnMetadata.getRawForwardIndexUncompressedValueSizeInBytes()).isEqualTo(10L * Integer.BYTES);
      assertThat(columnMetadata.getRawForwardIndexChunkCompressionType()).isNull();

      SegmentCompressionStatsContribution contribution = SegmentCompressionStatsReader.read(metadata, true);
      assertThat(contribution.isComplete()).isTrue();
      assertThat(contribution.getUncompressedValueSizeInBytes()).isEqualTo(10L * Integer.BYTES);
      ColumnCompressionStatsContribution.EncodingContribution encoding =
          contribution.getColumnCompressionStats().get("value").getEncodingBreakdown().get(0);
      assertThat(encoding.getEncoding()).isEqualTo(FieldConfig.EncodingType.RAW);
      assertThat(encoding.getChunkCompressionType()).isNull();
    } finally {
      FileUtils.deleteQuietly(outputDir);
    }
  }

  @Test
  public void testServerRejectsOversizedColumnContributionResponse() {
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getColumnMetadataMap()).thenReturn(new TreeMap<>(Map.of(
        "column", mock(ColumnMetadata.class))));
    ImmutableSegment segment = mock(ImmutableSegment.class);
    when(segment.getSegmentMetadata()).thenReturn(segmentMetadata);

    assertThatThrownBy(() -> TablesResource.addColumnContributions(
        ServerCompressionStatsResponse.MAX_COLUMN_CONTRIBUTIONS_PER_RESPONSE, segment, null))
        .isInstanceOfSatisfying(WebApplicationException.class,
            e -> assertThat(e.getResponse().getStatus()).isEqualTo(413));
  }

  @Test
  public void testColumnContributionCountExcludesVirtualColumns() {
    SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
    ImmutableSegment segment = mock(ImmutableSegment.class);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getPhysicalColumnNames()).thenReturn(Set.of("physical"));

    assertThat(TablesResource.addColumnContributions(0, segment, null)).isEqualTo(1);
    assertThat(TablesResource.addColumnContributions(0, segment, Set.of("virtual"))).isEqualTo(0);
    assertThat(TablesResource.addColumnContributions(0, segment, Set.of("physical", "virtual"))).isEqualTo(1);
  }

  private static void assertCompleteZeroByteStats(SegmentCompressionStatsContribution contribution) {
    assertThat(contribution.isComplete()).isTrue();
    assertThat(contribution.getUncompressedValueSizeInBytes()).isEqualTo(0L);
    assertThat(contribution.getForwardIndexAndDictionaryStorageSizeInBytes()).isEqualTo(0L);
    assertThat(contribution.getColumnCompressionStats()).isNull();
  }
}
