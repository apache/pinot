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
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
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
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Verifies segment metadata property parsing, including compression-statistics fields.
public class SegmentMetadataUtilsTest {
  private static final String SEGMENT_NAME = "streamOffsetsSegment";
  private static final String START_OFFSET = V1Constants.MetadataKeys.Segment.Realtime.START_OFFSET;
  private static final String END_OFFSET = V1Constants.MetadataKeys.Segment.Realtime.END_OFFSET;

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
    // The error names the offset that is not preserved, and only that one
    assertCheckFails(() -> SegmentMetadataUtils.checkStreamOffsetsPreserved(SEGMENT_NAME, offset, "100"),
        START_OFFSET, offset);
    assertCheckFails(() -> SegmentMetadataUtils.checkStreamOffsetsPreserved(SEGMENT_NAME, "100", offset), END_OFFSET,
        offset);
  }

  @DataProvider(name = "streamOffsetMismatchReasons")
  public Object[][] streamOffsetMismatchReasons() {
    return new Object[][]{
        {"p0,${segment.name},100", "it has a variable reference like ${...}"},
        {" p0", "it would be read back as: [p0]"},
        {"p0 ", "it would be read back as: [p0]"}
    };
  }

  /// The error says why the offset is not preserved.
  @Test(dataProvider = "streamOffsetMismatchReasons")
  public void testStreamOffsetMismatchReason(String offset, String expectedReason) {
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> SegmentMetadataUtils.checkStreamOffsetsPreserved(SEGMENT_NAME, offset, "100"));
    assertTrue(exception.getMessage().contains(expectedReason), exception.getMessage());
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

  @DataProvider(name = "streamOffsetsForRewrite")
  public Object[][] streamOffsetsForRewrite() {
    return new Object[][]{
        // segment start/end offset, preferred start/end offset, expected start/end offset
        // The preferred offsets are kept over the ones recorded in the segment
        {"100", "200", "300", "400", "300", "400"},
        // They also bring the offsets back to a segment that lost them in an earlier rewrite
        {null, null, "300", "400", "300", "400"},
        // A segment with only one of the offsets gets both of the preferred ones, never one from each
        {"100", null, "300", "400", "300", "400"},
        {null, "200", "300", "400", "300", "400"},
        // The offsets recorded in the segment are kept when there are no preferred ones
        {"100", "200", null, null, "100", "200"},
        // Half of the offsets are not usable, and the two halves are never put together
        {"100", "200", "300", null, "100", "200"},
        {"100", "200", null, "400", "100", "200"},
        {null, null, "300", null, null, null},
        {"100", null, null, "400", null, null},
        // A segment without offsets stays without them
        {null, null, null, null, null, null}
    };
  }

  @Test(dataProvider = "streamOffsetsForRewrite")
  public void testResolveStreamOffsetsForRewrite(@Nullable String segmentStartOffset,
      @Nullable String segmentEndOffset, @Nullable String preferredStartOffset, @Nullable String preferredEndOffset,
      @Nullable String expectedStartOffset, @Nullable String expectedEndOffset) {
    SegmentZKPropsConfig streamOffsets = SegmentMetadataUtils.resolveStreamOffsetsForRewrite(
        mockSegmentMetadata(segmentStartOffset, segmentEndOffset),
        newStreamOffsets(preferredStartOffset, preferredEndOffset));
    assertStreamOffsets(streamOffsets, expectedStartOffset, expectedEndOffset);
  }

  /// The offsets recorded in the segment are kept when there are no preferred offsets at all.
  @Test
  public void testResolveStreamOffsetsForRewriteWithoutPreferredOffsets() {
    assertStreamOffsets(SegmentMetadataUtils.resolveStreamOffsetsForRewrite(mockSegmentMetadata("100", "200"), null),
        "100", "200");
    assertNull(SegmentMetadataUtils.resolveStreamOffsetsForRewrite(mockSegmentMetadata(null, null), null));
  }

  /// Only the offsets to keep are checked, so the ones that are not used do not fail the rewrite.
  @Test
  public void testResolveStreamOffsetsForRewriteIgnoresUnusedOffsets() {
    // Valid preferred offsets are kept even when the ones recorded in the segment would not be preserved
    assertStreamOffsets(SegmentMetadataUtils.resolveStreamOffsetsForRewrite(
        mockSegmentMetadata(" 100", "${segment.name}"), newStreamOffsets("300", "400")), "300", "400");
    // An incomplete pair of preferred offsets is not used, so it is not checked either
    assertStreamOffsets(SegmentMetadataUtils.resolveStreamOffsetsForRewrite(mockSegmentMetadata("100", "200"),
        newStreamOffsets(" 300", null)), "100", "200");
  }

  @DataProvider(name = "streamOffsetsForRewriteNotPreserved")
  public Object[][] streamOffsetsForRewriteNotPreserved() {
    return new Object[][]{
        // segment start/end offset, preferred start/end offset, key and value of the offset that is not preserved
        // The preferred offsets are checked when they are kept
        {"100", "200", " 300", "400", START_OFFSET, " 300"},
        {"100", "200", "300", "${segment.name}", END_OFFSET, "${segment.name}"},
        // So are the ones recorded in the segment
        {"p0\\,100", "200", null, null, START_OFFSET, "p0\\,100"},
        {"100", "p0 ", "300", null, END_OFFSET, "p0 "}
    };
  }

  /// A rewrite fails before the rewritten segment is uploaded when the offsets to keep would not be preserved.
  @Test(dataProvider = "streamOffsetsForRewriteNotPreserved")
  public void testResolveStreamOffsetsForRewriteFailsWhenNotPreserved(String segmentStartOffset,
      String segmentEndOffset, @Nullable String preferredStartOffset, @Nullable String preferredEndOffset,
      String expectedKey, String expectedOffset) {
    SegmentMetadata segmentMetadata = mockSegmentMetadata(segmentStartOffset, segmentEndOffset);
    SegmentZKPropsConfig preferredOffsets = newStreamOffsets(preferredStartOffset, preferredEndOffset);
    assertCheckFails(() -> SegmentMetadataUtils.resolveStreamOffsetsForRewrite(segmentMetadata, preferredOffsets),
        expectedKey, expectedOffset);
  }

  private static void assertCheckFails(Runnable check, String expectedKey, String expectedOffset) {
    IllegalStateException exception = expectThrows(IllegalStateException.class, check::run);
    String message = exception.getMessage();
    assertTrue(message.contains(SEGMENT_NAME), message);
    assertTrue(message.contains(expectedKey + ": [" + expectedOffset + "]"), message);
    String otherKey = expectedKey.equals(START_OFFSET) ? END_OFFSET : START_OFFSET;
    assertFalse(message.contains(otherKey), message);
  }

  private static void assertStreamOffsets(@Nullable SegmentZKPropsConfig streamOffsets,
      @Nullable String expectedStartOffset, @Nullable String expectedEndOffset) {
    if (expectedStartOffset == null) {
      assertNull(streamOffsets);
    } else {
      assertNotNull(streamOffsets);
      assertEquals(streamOffsets.getStartOffset(), expectedStartOffset);
      assertEquals(streamOffsets.getEndOffset(), expectedEndOffset);
    }
  }

  private static SegmentMetadata mockSegmentMetadata(@Nullable String startOffset, @Nullable String endOffset) {
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getName()).thenReturn(SEGMENT_NAME);
    when(segmentMetadata.getStartOffset()).thenReturn(startOffset);
    when(segmentMetadata.getEndOffset()).thenReturn(endOffset);
    return segmentMetadata;
  }

  private static SegmentZKPropsConfig newStreamOffsets(@Nullable String startOffset, @Nullable String endOffset) {
    SegmentZKPropsConfig streamOffsets = new SegmentZKPropsConfig();
    streamOffsets.setStartOffset(startOffset);
    streamOffsets.setEndOffset(endOffset);
    return streamOffsets;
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
