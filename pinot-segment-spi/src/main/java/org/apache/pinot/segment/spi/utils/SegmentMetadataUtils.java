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

  /// Returns whether the given stream offset is read back exactly from segment metadata written with
  /// [#setStreamOffset], both by [#getStreamOffset] and by a plain [PropertiesConfiguration#getString], which is how
  /// older versions read it, also after the segment metadata is loaded and saved again, which every segment build does
  /// when it converts the segment format. It is not when the offset has:
  /// - a variable reference like `${...}`, which [PropertiesConfiguration#getString] interpolates. A `${` without a
  ///   later `}` is not a reference and is kept as is
  /// - leading or trailing whitespace, which is trimmed
  /// - a comma along with two backslashes in a row or a backslash before a comma, because backslash escapes in a value
  ///   with a comma are processed again each time the segment metadata is loaded
  /// - a character that is not written correctly, such as a supplementary character
  ///
  /// The offset is written to segment metadata in memory, which is loaded, saved and loaded again to check it.
  public static boolean isStreamOffsetPreserved(String offset) {
    // A reference may resolve in the actual segment metadata (e.g. `${segment.name}`) but not in the one used for the
    // check below, so reject any reference upfront
    int variableStart = offset.indexOf("${");
    if (variableStart >= 0 && offset.indexOf('}', variableStart + 2) >= 0) {
      return false;
    }
    try {
      PropertiesConfiguration properties =
          CommonsConfigurationUtils.fromInputStream(null, true, PropertyIOFactoryKind.DefaultIOFactory);
      setStreamOffset(properties, Realtime.START_OFFSET, offset);
      for (int i = 0; i < 2; i++) {
        properties = saveAndLoad(properties);
        if (!offset.equals(getStreamOffset(properties, Realtime.START_OFFSET)) || !offset.equals(
            properties.getString(Realtime.START_OFFSET, null))) {
          return false;
        }
      }
      return true;
    } catch (ConfigurationException e) {
      return false;
    }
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
  public static void checkStreamOffsetsPreserved(String segmentName, String startOffset, String endOffset) {
    Preconditions.checkState(isStreamOffsetPreserved(startOffset) && isStreamOffsetPreserved(endOffset),
        "Cannot keep stream start offset: [%s] and end offset: [%s] of segment: %s, they would not be read back "
            + "exactly from the segment metadata", startOffset, endOffset, segmentName);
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
