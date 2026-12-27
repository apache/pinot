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

import com.google.common.base.Preconditions;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.util.Collection;
import java.util.Map;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.convert.ListDelimiterHandler;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.commons.configuration2.io.FileHandler;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants.MetadataKeys.Segment.Realtime;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.env.CommonsConfigurationUtils;
import org.apache.pinot.spi.env.PropertyIOFactoryKind;


public class SegmentMetadataUtils {
  private SegmentMetadataUtils() {
  }

  /// Sets the given stream offset as a single value under the given key of the given segment metadata, or clears the
  /// property when there is no offset.
  ///
  /// A stream offset is an opaque string. Set as is, an offset with commas would be stored as a list split on the
  /// commas, and reading it as a string returns only the part before the first comma, so the commas are escaped. The
  /// offset is then read back exactly by [#getStreamOffset] and by a plain [PropertiesConfiguration#getString], which
  /// is how older versions read it, also after the segment metadata is loaded and saved again, unless
  /// [#isStreamOffsetPreserved] says otherwise.
  public static void setStreamOffset(PropertiesConfiguration properties, String key, @Nullable String offset) {
    if (offset == null) {
      properties.clearProperty(key);
    } else {
      properties.setProperty(key,
          properties.getListDelimiterHandler().escape(offset, ListDelimiterHandler.NOOP_TRANSFORMER));
    }
  }

  /// Returns the stream offset stored under the given key of the given segment metadata, or `null` if there is none.
  ///
  /// The raw value is returned, because [PropertiesConfiguration#getString] would interpolate variables such as
  /// `${segment.name}` in it. Segments used to be written with an offset that has commas split into a list on them,
  /// and the offset of such a segment is put back together. Whitespace next to a comma and some backslashes were
  /// already lost when such a segment was written, and cannot be restored.
  @Nullable
  public static String getStreamOffset(PropertiesConfiguration properties, String key) {
    Object value = properties.getProperty(key);
    if (value instanceof Collection) {
      return ((Collection<?>) value).stream().map(String::valueOf).collect(Collectors.joining(","));
    }
    return value != null ? value.toString() : null;
  }

  /// Returns whether the given stream offset is safe to keep in segment metadata written with [#setStreamOffset],
  /// i.e. whether it is read back exactly by both the current reader, [#getStreamOffset], and the legacy one, a plain
  /// [PropertiesConfiguration#getString], which is how older versions read it. This holds also after the segment
  /// metadata is loaded and saved again, which every segment build does when it converts the segment format. It is not
  /// safe when the offset has:
  /// - a variable reference like `${...}`, which [PropertiesConfiguration#getString] may interpolate. Any complete
  ///   reference is rejected, even one that would stay unresolved, because whether it resolves depends on the actual
  ///   segment metadata (e.g. `${segment.name}`), the system properties and the environment. A `${` without a later
  ///   `}` is not a reference and is kept as is
  /// - leading or trailing whitespace, which is trimmed
  /// - a comma along with two backslashes in a row or a backslash before a comma, because backslash escapes in a value
  ///   with a comma are processed again each time the segment metadata is loaded
  /// - a character that is not written correctly, such as a supplementary character
  ///
  /// The offset is written to segment metadata in memory, which is loaded, saved and loaded again to check it.
  /// [#checkStreamOffsetsPreserved] reports why an offset is not safe.
  public static boolean isStreamOffsetPreserved(String offset) {
    try {
      return getStreamOffsetMismatch(offset) == null;
    } catch (ConfigurationException e) {
      return false;
    }
  }

  /// Returns why the given stream offset is not safe to keep in segment metadata, or `null` if it is, see
  /// [#isStreamOffsetPreserved].
  @Nullable
  private static String getStreamOffsetMismatch(String offset)
      throws ConfigurationException {
    int variableStart = offset.indexOf("${");
    if (variableStart >= 0 && offset.indexOf('}', variableStart + 2) >= 0) {
      return "it has a variable reference like ${...}, which older versions may interpolate when they read it";
    }
    PropertiesConfiguration properties =
        CommonsConfigurationUtils.fromInputStream(null, true, PropertyIOFactoryKind.DefaultIOFactory);
    setStreamOffset(properties, Realtime.START_OFFSET, offset);
    for (int i = 0; i < 2; i++) {
      properties = saveAndLoad(properties);
      String when = i == 0 ? "" : " once the segment metadata is loaded and saved again";
      String value = getStreamOffset(properties, Realtime.START_OFFSET);
      if (!offset.equals(value)) {
        return String.format("it would be read back as: [%s]%s", value, when);
      }
      value = properties.getString(Realtime.START_OFFSET, null);
      if (!offset.equals(value)) {
        return String.format("older versions would read it back as: [%s]%s", value, when);
      }
    }
    return null;
  }

  private static PropertiesConfiguration saveAndLoad(PropertiesConfiguration properties)
      throws ConfigurationException {
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    new FileHandler(properties).save(outputStream);
    return CommonsConfigurationUtils.fromInputStream(new ByteArrayInputStream(outputStream.toByteArray()), true,
        PropertyIOFactoryKind.DefaultIOFactory);
  }

  /// Checks that the given stream start/end offsets of the given segment are read back exactly from the metadata of a
  /// segment rebuilt with them, see [#isStreamOffsetPreserved]. Otherwise uploading the rebuilt segment would change
  /// the offsets in the segment ZK metadata.
  ///
  /// @throws IllegalStateException naming the first offset that is not safe to keep, its metadata key and the reason
  public static void checkStreamOffsetsPreserved(String segmentName, String startOffset, String endOffset) {
    checkStreamOffsetPreserved(segmentName, Realtime.START_OFFSET, startOffset);
    checkStreamOffsetPreserved(segmentName, Realtime.END_OFFSET, endOffset);
  }

  private static void checkStreamOffsetPreserved(String segmentName, String key, String offset) {
    String mismatch;
    try {
      mismatch = getStreamOffsetMismatch(offset);
    } catch (ConfigurationException e) {
      throw new IllegalStateException(
          String.format("Cannot keep %s: [%s] of segment: %s, failed to check whether it is read back exactly from the "
              + "segment metadata", key, offset, segmentName), e);
    }
    Preconditions.checkState(mismatch == null, "Cannot keep %s: [%s] of segment: %s, %s", key, offset, segmentName,
        mismatch);
  }

  /// Returns the stream start/end offsets to keep when the segment with the given metadata is rewritten under the same
  /// name, or `null` if there are none.
  ///
  /// The offsets are not derived from the data, so they are lost unless carried over to the rewritten segment. The
  /// preferred offsets, e.g. the ones in the segment ZK metadata, are kept when both of them are available, otherwise
  /// the ones recorded in the original segment are kept when both of them are available. The two offsets always come
  /// from the same place, never one from each. Only the offsets to keep are checked, so an offset that is not used
  /// does not fail the rewrite.
  ///
  /// @param preferredOffsets The offsets to keep over the ones recorded in the original segment, or `null` if there
  ///                         are none. They are ignored unless both of them are set.
  /// @throws IllegalStateException if the offsets to keep would not be read back exactly from the rewritten segment,
  ///                               see [#checkStreamOffsetsPreserved], so that the rewrite fails before the rewritten
  ///                               segment is uploaded and changes them
  @Nullable
  public static SegmentZKPropsConfig resolveStreamOffsetsForRewrite(SegmentMetadata originalMetadata,
      @Nullable SegmentZKPropsConfig preferredOffsets) {
    String startOffset = preferredOffsets != null ? preferredOffsets.getStartOffset() : null;
    String endOffset = preferredOffsets != null ? preferredOffsets.getEndOffset() : null;
    if (startOffset == null || endOffset == null) {
      startOffset = originalMetadata.getStartOffset();
      endOffset = originalMetadata.getEndOffset();
      if (startOffset == null || endOffset == null) {
        return null;
      }
    }
    checkStreamOffsetsPreserved(originalMetadata.getName(), startOffset, endOffset);
    SegmentZKPropsConfig streamOffsets = new SegmentZKPropsConfig();
    streamOffsets.setStartOffset(startOffset);
    streamOffsets.setEndOffset(endOffset);
    return streamOffsets;
  }

  public static PropertiesConfiguration getPropertiesConfiguration(File indexDir)
      throws ConfigurationException {
    File metadataFile = SegmentDirectoryPaths.findMetadataFile(indexDir);
    Preconditions.checkNotNull(metadataFile, "Cannot find segment metadata file under directory: %s", indexDir);
    return CommonsConfigurationUtils.fromFile(metadataFile);
  }

  public static PropertiesConfiguration getPropertiesConfiguration(SegmentMetadata segmentMetadata)
      throws ConfigurationException {
    File indexDir = segmentMetadata.getIndexDir();
    Preconditions.checkState(indexDir != null, "Cannot get PropertiesConfiguration from in-memory segment: %s",
        segmentMetadata.getName());
    return getPropertiesConfiguration(indexDir);
  }

  public static void savePropertiesConfiguration(PropertiesConfiguration propertiesConfiguration, File indexDir) {
    File metadataFile = SegmentDirectoryPaths.findMetadataFile(indexDir);
    Preconditions.checkState(metadataFile != null, "Cannot find segment metadata file under directory: %s", indexDir);
    CommonsConfigurationUtils.saveToFile(propertiesConfiguration, metadataFile);
  }

  /// Writes the given key→value updates to the segment's `metadata.properties` and reloads metadata. A `null`
  /// value removes the property instead of writing it, so callers can drop a key by mapping it to `null`.
  public static SegmentMetadata updateMetadataProperties(SegmentDirectory segmentDirectory,
      Map<String, String> metadataProperties)
      throws Exception {
    SegmentMetadata segmentMetadata = segmentDirectory.getSegmentMetadata();
    PropertiesConfiguration propertiesConfiguration = SegmentMetadataUtils.getPropertiesConfiguration(segmentMetadata);
    for (Map.Entry<String, String> entry : metadataProperties.entrySet()) {
      String key = entry.getKey();
      String value = entry.getValue();
      if (value != null) {
        propertiesConfiguration.setProperty(key, value);
      } else {
        propertiesConfiguration.clearProperty(key);
      }
    }
    savePropertiesConfiguration(propertiesConfiguration, segmentMetadata.getIndexDir());
    // TODO: Revisit if we can save the overhead of reloading the metadata when invoked from ForwardIndexHandler
    segmentDirectory.reloadMetadata();
    return segmentDirectory.getSegmentMetadata();
  }
}
