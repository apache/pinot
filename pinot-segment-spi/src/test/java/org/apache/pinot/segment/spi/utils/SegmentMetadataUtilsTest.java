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
package org.apache.pinot.segment.spi.utils;

import java.io.File;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.env.CommonsConfigurationUtils;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// Verifies segment metadata property parsing, including compression-statistics fields.
public class SegmentMetadataUtilsTest {
  private static final String SEGMENT_NAME = "streamOffsetsSegment";
  private static final String START_OFFSET = V1Constants.MetadataKeys.Segment.Realtime.START_OFFSET;

  private File _indexDir;

  @BeforeMethod
  public void setUp()
      throws Exception {
    _indexDir = new File(FileUtils.getTempDirectory(), getClass().getSimpleName() + '-' + UUID.randomUUID());
    FileUtils.forceMkdir(_indexDir);
    PropertiesConfiguration properties = new PropertiesConfiguration();
    properties.setProperty("existingKey", "oldValue");
    CommonsConfigurationUtils.saveToFile(properties,
        new File(_indexDir, V1Constants.MetadataKeys.METADATA_FILE_NAME));
  }

  @AfterMethod
  public void tearDown() {
    FileUtils.deleteQuietly(_indexDir);
  }

  @Test
  public void testUpdatePersistsSetAndClearAndReloadsMetadata()
      throws Exception {
    SegmentMetadataImpl metadata = mock(SegmentMetadataImpl.class);
    when(metadata.getIndexDir()).thenReturn(_indexDir);
    SegmentDirectory segmentDirectory = mock(SegmentDirectory.class);
    when(segmentDirectory.getSegmentMetadata()).thenReturn(metadata);
    Map<String, String> updates = new HashMap<>();
    updates.put("newKey", "newValue");
    updates.put("existingKey", null);

    SegmentMetadataUtils.updateMetadataProperties(segmentDirectory, updates);

    PropertiesConfiguration persisted = SegmentMetadataUtils.getPropertiesConfiguration(_indexDir);
    assertEquals(persisted.getString("newKey"), "newValue");
    assertFalse(persisted.containsKey("existingKey"));
    verify(segmentDirectory).reloadMetadata();
  }

  @DataProvider(name = "preservedStreamOffsets")
  public Object[][] preservedStreamOffsets() {
    return new Object[][]{
        // Kafka and Kinesis offsets
        {"12345"},
        {"{\"shardId-000000000000\":\"49590338271490256608559692538361571095921575989136588898\"}"},
        // Commas, with or without whitespace next to them
        {"p0,100"},
        {"{p0=100, p1=110}"},
        {",,"},
        // Backslashes, along with commas as long as no backslash is followed by another one or by a comma
        {"{\"k\":\"a\\\"b\",\"c\":1}"},
        {"a\\b,c\\"},
        {"a\\b"},
        {"\\\\"},
        // A `${` without a later `}` is not a variable reference
        {"p0,100${open"},
        {"}${"},
        // Characters that the properties file escapes
        {"k=v:w#x!y"},
        {"caf\u00e9"},
        {"tab\tand\nnewline"},
        {""}
    };
  }

  /// A stream offset is read back exactly, both by [SegmentMetadataUtils#getStreamOffset] and by a plain
  /// `getString()`, which is how older versions read it, also after the segment metadata is loaded and saved again.
  @Test(dataProvider = "preservedStreamOffsets")
  public void testStreamOffsetPreserved(String offset)
      throws Exception {
    PropertiesConfiguration properties = writeAndReadStreamOffset(offset);
    assertEquals(SegmentMetadataUtils.getStreamOffset(properties, START_OFFSET), offset);
    assertEquals(properties.getString(START_OFFSET, null), offset);
    SegmentMetadataUtils.savePropertiesConfiguration(properties, _indexDir);
    properties = SegmentMetadataUtils.getPropertiesConfiguration(_indexDir);
    assertEquals(SegmentMetadataUtils.getStreamOffset(properties, START_OFFSET), offset);
    assertEquals(properties.getString(START_OFFSET, null), offset);
    assertTrue(SegmentMetadataUtils.isStreamOffsetPreserved(offset));
    SegmentMetadataUtils.checkStreamOffsetsPreserved(SEGMENT_NAME, offset, offset);
  }

  @DataProvider(name = "notPreservedStreamOffsets")
  public Object[][] notPreservedStreamOffsets() {
    return new Object[][]{
        // A plain getString() interpolates variables
        {"p0,${segment.name},100"},
        {"${sys:user.name}"},
        // Leading and trailing whitespace is trimmed
        {" p0"},
        {"p0 "},
        // Backslash escapes in a value with a comma are processed again when it is loaded, so an escaped backslash in
        // a JSON string loses a backslash, and a backslash before a comma splits the offset
        {"{\"k\":\"a\\\\b\",\"c\":1}"},
        {"p0\\,100"},
        // A supplementary character is not written correctly
        {"p0\uD83D\uDE00"}
    };
  }

  /// A rewrite must not keep a stream offset which some version does not read back exactly, as it would change the
  /// offset in the segment ZK metadata on upload.
  @Test(dataProvider = "notPreservedStreamOffsets")
  public void testStreamOffsetNotPreserved(String offset)
      throws Exception {
    PropertiesConfiguration properties = writeAndReadStreamOffset(offset);
    assertNotEquals(properties.getString(START_OFFSET, null), offset);
    assertFalse(SegmentMetadataUtils.isStreamOffsetPreserved(offset));
    assertThrows(IllegalStateException.class,
        () -> SegmentMetadataUtils.checkStreamOffsetsPreserved(SEGMENT_NAME, offset, "100"));
    assertThrows(IllegalStateException.class,
        () -> SegmentMetadataUtils.checkStreamOffsetsPreserved(SEGMENT_NAME, "100", offset));
  }

  /// A stream offset is not interpolated, unlike a plain `getString()` of it.
  @Test
  public void testStreamOffsetNotInterpolated()
      throws Exception {
    String offset = "p0,${segment.name},100";
    PropertiesConfiguration properties = writeAndReadStreamOffset(offset);
    assertEquals(SegmentMetadataUtils.getStreamOffset(properties, START_OFFSET), offset);
    assertEquals(properties.getString(START_OFFSET, null), "p0," + SEGMENT_NAME + ",100");
  }

  /// Writes the given stream offset to the segment metadata file next to the segment name, and loads it back.
  private PropertiesConfiguration writeAndReadStreamOffset(String offset)
      throws Exception {
    PropertiesConfiguration properties = SegmentMetadataUtils.getPropertiesConfiguration(_indexDir);
    properties.setProperty(V1Constants.MetadataKeys.Segment.SEGMENT_NAME, SEGMENT_NAME);
    SegmentMetadataUtils.setStreamOffset(properties, START_OFFSET, offset);
    SegmentMetadataUtils.savePropertiesConfiguration(properties, _indexDir);
    return SegmentMetadataUtils.getPropertiesConfiguration(_indexDir);
  }
}
