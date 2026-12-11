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
package org.apache.pinot.spi.config.instance;

import java.util.Map;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.ReadMode;


public interface InstanceDataManagerConfig {

  PinotConfiguration getConfig();

  String getInstanceId();

  String getInstanceDataDir();

  String getConsumerDir();

  String getInstanceSegmentTarDir();

  String getTableDataManagerProviderClass();

  String getSegmentStoreUri();

  String getConsumerClientIdSuffix();

  ReadMode getReadMode();

  String getSegmentFormatVersion();

  String getAvgMultiValueCount();

  boolean isRealtimeOffHeapAllocation();

  boolean isDirectRealtimeOffHeapAllocation();

  boolean shouldReloadConsumingSegment();

  int getMaxParallelRefreshThreads();

  boolean isAsyncSegmentRefreshEnabled();

  int getMaxSegmentPreloadThreads();

  int getMaxParallelSegmentBuilds();

  int getMaxParallelSegmentDownloads();

  String getSegmentDirectoryLoader();

  long getErrorCacheSize();

  boolean isStreamSegmentDownloadUntar();

  long getStreamSegmentDownloadUntarRateLimit();

  int getDeletedTablesCacheTtlMinutes();

  int getDeletedSegmentsCacheSize();

  int getDeletedSegmentsCacheTtlMinutes();

  String getSegmentPeerDownloadScheme();

  PinotConfiguration getUpsertConfig();

  PinotConfiguration getDedupConfig();

  PinotConfiguration getAuthConfig();

  Map<String, Map<String, String>> getTierConfigs();

  boolean isUploadSegmentToDeepStore();

  boolean shouldCheckCRCOnSegmentLoad();

  /// Whether a segment written to local disk on the load path (downloaded, reloaded, reprocessed in place, moved to
  /// another tier or predownloaded) is synced to durable storage before it is served. Turning this off trades crash
  /// durability of those local copies for speed, e.g. on slow disks or filesystems that don't support fsync.
  default boolean shouldSyncSegmentOnLoad() {
    return true;
  }

  /// Whether a realtime segment built on this server is synced to durable storage when it is committed. Turning this
  /// off speeds up segment commit on slow disks or on filesystems that don't support fsync.
  default boolean shouldSyncSegmentOnCommit() {
    return true;
  }

  boolean isDimensionTablePreloadDisabled();

  /// Whether to upload a metadata tar sidecar with each committed REALTIME segment. Needs the direct server-to-store
  /// uploader and non-pauseless consumption; controller-upload commits and pauseless consumption create no sidecars.
  /// Keeping the sidecar after segment deletion is a controller setting (`controller.deleted.segments.preserveMetadata`
  /// with positive retention).
  default boolean isUploadSegmentMetadataTarGz() {
    return false;
  }

  /// Default for [#getUploadSegmentMetadataTarGzTimeoutMs].
  int DEFAULT_UPLOAD_SEGMENT_METADATA_TAR_GZ_TIMEOUT_MS = 10_000;

  /// Maximum time the segment commit waits for the best-effort metadata tar upload.
  default int getUploadSegmentMetadataTarGzTimeoutMs() {
    return DEFAULT_UPLOAD_SEGMENT_METADATA_TAR_GZ_TIMEOUT_MS;
  }
}
