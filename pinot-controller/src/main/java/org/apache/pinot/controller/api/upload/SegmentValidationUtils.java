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
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import javax.annotation.Nullable;
import javax.ws.rs.core.Response;
import org.apache.pinot.common.metrics.ControllerMeter;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.RetentionUtils;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.validation.StorageQuotaChecker;
import org.apache.pinot.segment.local.utils.TableConfigUtils;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.spi.config.table.QuotaEnforcementMode;
import org.apache.pinot.spi.config.table.SegmentPartitionConfig;
import org.apache.pinot.spi.config.table.SegmentsValidationAndRetentionConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.filesystem.LocalPinotFS;
import org.apache.pinot.spi.filesystem.PinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.plugin.PluginManager;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.TimeUtils;
import org.joda.time.Interval;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// SegmentValidationUtils provides utility methods to validate the segment during segment upload.
public class SegmentValidationUtils {
  private SegmentValidationUtils() {
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentValidationUtils.class);

  /// Validates a source before probing its size or copying it with the controller's storage credentials.
  /// Built-in staging uses files directly in the destination table directory. Controller configuration can grant
  /// access to separate staging directories for that table. Those directories must contain only trusted staging data.
  public static String validateMetadataCopySource(String source, URI dataDir, String rawTableName,
      List<String> stagingDirs) {
    try {
      URI sourceUri = new URI(source);
      if (dataDir.getScheme().equals(sourceUri.getScheme()) && isAbsoluteStoragePath(sourceUri)
          && !rawTableName.isEmpty() && !rawTableName.equals(".") && !rawTableName.equals("..")
          && rawTableName.indexOf('/') < 0 && rawTableName.indexOf('\\') < 0 && rawTableName.indexOf('%') < 0
          && rawTableName.indexOf('?') < 0 && rawTableName.indexOf('#') < 0) {
        String scheme = sourceUri.getScheme();
        boolean localFileSystem = PinotFSFactory.isSchemeRegisteredWith(scheme, LocalPinotFS.class);
        if (CommonConstants.Segment.LOCAL_SEGMENT_SCHEME.equals(scheme)) {
          if (localFileSystem && sourceUri.getRawAuthority() == null) {
            Path sourcePath = resolveLocalStoragePath(sourceUri);
            Path tableDir = localStoragePath(dataDir).toRealPath().resolve(URIUtils.decode(rawTableName));
            if (Files.isRegularFile(sourcePath, LinkOption.NOFOLLOW_LINKS)
                || Files.notExists(sourcePath, LinkOption.NOFOLLOW_LINKS)) {
              if (tableDir.equals(sourcePath.getParent())) {
                // Use the controller's spelling of the directory to preserve in-place pushes and sidecar checks.
                String fileName = URIUtils.encode(sourcePath.getFileName().toString());
                return URIUtils.getUri(dataDir.toString(), rawTableName, fileName).toString();
              }
              if (stagingDirs.stream().anyMatch(dir -> isLocalStagingSource(sourcePath, dir))) {
                return sourcePath.toUri().toASCIIString().replace("+", "%2B");
              }
            }
          }
        } else if (!localFileSystem) {
          URI tableDir = URIUtils.getUri(dataDir.toString(), rawTableName);
          boolean bucketFileSystem = usesUriBucket(scheme);
          boolean sameAuthority = Objects.equals(sourceUri.getRawAuthority(), dataDir.getRawAuthority());
          if (isRemoteStagingSource(sourceUri, tableDir, true, bucketFileSystem)
              || ((sameAuthority || bucketFileSystem)
                  && stagingDirs.stream().anyMatch(dir -> isRemoteStagingSource(sourceUri, dir, bucketFileSystem)))) {
            return source;
          }
        }
      }
    } catch (URISyntaxException | IOException | IllegalArgumentException e) {
      LOGGER.debug("Could not validate the metadata upload source", e);
    }
    throw new ControllerApplicationException(LOGGER, "Metadata upload source must be in the table directory or in "
        + "a staging directory configured by " + ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES,
        Response.Status.BAD_REQUEST);
  }

  private static boolean isAbsoluteStoragePath(URI uri) {
    return uri.getRawPath() != null && uri.getRawPath().startsWith("/")
        && uri.getRawQuery() == null && uri.getRawFragment() == null;
  }

  private static Path localStoragePath(URI uri) {
    // Match LocalPinotFS, which form-decodes the raw URI path.
    return new File(URIUtils.decode(uri.getRawPath())).toPath();
  }

  private static Path resolveLocalStoragePath(URI uri)
      throws IOException {
    Path path = localStoragePath(uri);
    if (!path.equals(path.normalize())) {
      throw new IllegalArgumentException("Storage path must be normalized");
    }
    // An idempotent upload can arrive after staging cleanup. Resolve all existing ancestors, including symlinks,
    // while allowing the missing portion to remain absent. A dangling symlink fails to resolve.
    Path existing = path;
    while (existing.getParent() != null && Files.notExists(existing, LinkOption.NOFOLLOW_LINKS)) {
      existing = existing.getParent();
    }
    return existing.toRealPath().resolve(existing.relativize(path));
  }

  private static boolean isLocalStagingSource(Path source, String stagingDir) {
    try {
      URI uri = URIUtils.getUri(stagingDir);
      if (CommonConstants.Segment.LOCAL_SEGMENT_SCHEME.equals(uri.getScheme()) && uri.getRawAuthority() == null
          && isAbsoluteStoragePath(uri)) {
        Path root = resolveLocalStoragePath(uri);
        return !source.equals(root) && source.startsWith(root);
      }
    } catch (IOException | IllegalArgumentException e) {
      // An unavailable staging directory does not grant access.
    }
    return false;
  }

  private static boolean usesUriBucket(String scheme) {
    // S3 and GCS select the bucket from the URI. Other plugins can use a single configured namespace regardless
    // of the authority, so only accept alternate authorities when the corresponding plugin is registered.
    return switch (scheme) {
      case "s3", "s3a" -> isRegisteredBucketFileSystem(scheme, "pinot-s3", "S3PinotFS");
      case "gs" -> isRegisteredBucketFileSystem(scheme, "pinot-gcs", "GcsPinotFS");
      default -> false;
    };
  }

  private static boolean isRegisteredBucketFileSystem(String scheme, String pluginName, String simpleClassName) {
    String className = "org.apache.pinot.plugin.filesystem." + simpleClassName;
    return isRegisteredFileSystem(scheme, className) || isRegisteredFileSystem(scheme, pluginName + ":" + className);
  }

  private static boolean isRegisteredFileSystem(String scheme, String className) {
    try {
      Class<? extends PinotFS> pluginClass = PluginManager.get().loadClass(className).asSubclass(PinotFS.class);
      return PinotFSFactory.isSchemeRegisteredWith(scheme, pluginClass);
    } catch (Exception | LinkageError e) {
      // The optional plugin or plugin realm may be absent.
      return false;
    }
  }

  private static boolean isRemoteStagingSource(URI source, String stagingDir, boolean bucketFileSystem) {
    try {
      return isRemoteStagingSource(source, URIUtils.getUri(stagingDir), false, bucketFileSystem);
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  private static boolean isRemoteStagingSource(URI source, URI root, boolean directChild, boolean collapseSeparators) {
    // Some plugins form-decode the raw URI path. Require containment under both path interpretations.
    return source.getScheme().equals(root.getScheme())
        && Objects.equals(source.getRawAuthority(), root.getRawAuthority()) && isAbsoluteStoragePath(root)
        && isStagingPath(source.getPath(), root.getPath(), directChild, collapseSeparators)
        && isStagingPath(URIUtils.decode(source.getRawPath()), URIUtils.decode(root.getRawPath()), directChild,
            collapseSeparators);
  }

  private static boolean isStagingPath(String source, String root, boolean directChild, boolean collapseSeparators) {
    if (source.indexOf('%') >= 0 || source.indexOf('\\') >= 0) {
      return false;
    }
    Path sourcePath = Path.of(source);
    Path rootPath = Path.of(root);
    if (!sourcePath.equals(sourcePath.normalize()) || !rootPath.equals(rootPath.normalize())) {
      return false;
    }
    if (collapseSeparators) {
      // S3 and GCS collapse consecutive separators when looking up object keys.
      return directChild ? rootPath.equals(sourcePath.getParent())
          : !rootPath.equals(sourcePath) && sourcePath.startsWith(rootPath);
    }
    String prefix = root.endsWith("/") ? root : root + "/";
    return source.startsWith(prefix) && source.length() > prefix.length() && !source.endsWith("/")
        && (!directChild || source.indexOf('/', prefix.length()) < 0);
  }

  public static void validateTimeInterval(SegmentMetadata segmentMetadata, TableConfig tableConfig) {
    Interval timeInterval = segmentMetadata.getTimeInterval();
    if (timeInterval != null) {
      if (!TimeUtils.isValidTimeInterval(timeInterval)) {
        throw new ControllerApplicationException(LOGGER, String.format(
            "Invalid segment start/end time: %s (in millis: %d/%d) for segment: %s of table: %s, must be between: %s",
            timeInterval, timeInterval.getStartMillis(), timeInterval.getEndMillis(), segmentMetadata.getName(),
            tableConfig.getTableName(), TimeUtils.VALID_TIME_INTERVAL), Response.Status.FORBIDDEN);
      }
    } else {
      String timeColumn = tableConfig.getValidationConfig().getTimeColumnName();
      if (timeColumn != null) {
        throw new ControllerApplicationException(LOGGER,
            String.format("Failed to find time interval in segment: %s for table: %s with time column: %s",
                segmentMetadata.getName(), tableConfig.getTableName(), timeColumn), Response.Status.FORBIDDEN);
      }
    }
  }

  public static void validateUpsertSegmentPartitionMetadata(SegmentMetadata segmentMetadata, TableConfig tableConfig) {
    // Scope this upload guard to offline upsert. Realtime upsert upload flows need CONSUMING/COMPLETED
    // partition-column resolution, so avoid applying the OFFLINE lookup below to realtime tables.
    if (tableConfig.getTableType() != TableType.OFFLINE || !tableConfig.isUpsertEnabled()) {
      return;
    }

    String partitionColumn = getPartitionColumn(tableConfig);
    if (partitionColumn == null) {
      return;
    }

    ColumnMetadata columnMetadata = segmentMetadata.getColumnMetadataFor(partitionColumn);
    Set<Integer> partitions = columnMetadata != null ? columnMetadata.getPartitions() : null;
    if (partitions == null || partitions.size() != 1) {
      throw new ControllerApplicationException(LOGGER,
          "Uploaded segment: " + segmentMetadata.getName() + " for offline upsert table: "
              + tableConfig.getTableName() + " must contain exactly one partition id for column: " + partitionColumn
              + ", got: " + partitions, Response.Status.BAD_REQUEST);
    }
  }

  /// Returns the partition column configured for segment assignment, falling back to the single column of the segment
  /// partition config, or `null` if neither is available.
  @Nullable
  private static String getPartitionColumn(TableConfig tableConfig) {
    String partitionColumn = TableConfigUtils.getPartitionColumn(tableConfig);
    if (partitionColumn != null) {
      return partitionColumn;
    }
    SegmentPartitionConfig segmentPartitionConfig = tableConfig.getIndexingConfig().getSegmentPartitionConfig();
    if (segmentPartitionConfig != null) {
      Map<String, ?> columnPartitionMap = segmentPartitionConfig.getColumnPartitionMap();
      if (columnPartitionMap.size() == 1) {
        return columnPartitionMap.keySet().iterator().next();
      }
    }
    return null;
  }

  /// When `controller.segment.upload.reject.out.of.retention` is true on the controller, rejects the upload if
  /// the segment's data end time (from segment file metadata) is past the table's `retentionTimeValue` /
  /// `retentionTimeUnit` window. This matches the retention manager's time-based boundary. It does not model the
  /// hybrid retention strategy (`controller.enable.hybrid.table.retention.strategy`), under which the REALTIME side of
  /// a hybrid table is purged by the offline time boundary instead of the retention window. The two boundaries are
  /// independent there, so this check can be either stricter or looser than what the retention manager purges.
  /// **Index creation time is not** used as a fallback here: it can reflect upstream segment timestamps (for example
  /// upsert compaction) and is a poor proxy for the data window at upload time.
  ///
  /// Rejection uses HTTP 403 so callers that enable the controller flag can treat the response as a hard failure.
  /// Clients that do not enable the flag see no behavior change.
  ///
  /// Controller wiring: {@link org.apache.pinot.controller.api.resources.PinotSegmentUploadDownloadRestletResource}
  /// invokes this for single-segment upload only. METADATA batch upload (`POST /segments/batchUpload`) and
  /// reingested-segment upload do not call it.
  ///
  /// Minion task uploads are not exempt. Purge, UpsertCompaction and RefreshSegment always push through this
  /// single-segment endpoint. RealtimeToOffline, MergeRollup and UpsertCompactMerge do too unless `batchSegmentUpload`
  /// is enabled for the task. A rejected RealtimeToOffline upload does not advance the task watermark, so the same
  /// window is retried on every run until the source segments age out.
  ///
  /// For tables where the retention manager does not apply time-based retention to completed segments (offline tables
  /// whose batch ingestion type is not `APPEND`), this method returns without evaluating retention.
  public static void rejectUploadIfOutOfRetention(SegmentMetadata segmentMetadata, TableConfig tableConfig,
      long currentTimeMs, boolean rejectOutOfRetention, @Nullable ControllerMetrics controllerMetrics) {
    if (!rejectOutOfRetention) {
      return;
    }
    if (!RetentionUtils.shouldManageTimeBasedDataRetention(tableConfig)) {
      return;
    }
    SegmentsValidationAndRetentionConfig validationConfig = tableConfig.getValidationConfig();
    OptionalLong retentionMsOpt = RetentionUtils.parseTableDataRetentionMillis(validationConfig);
    if (retentionMsOpt.isEmpty()) {
      return;
    }
    long retentionMs = retentionMsOpt.getAsLong();
    if (RetentionUtils.isPurgeable(tableConfig.getTableName(), segmentMetadata, retentionMs, currentTimeMs)) {
      if (controllerMetrics != null) {
        controllerMetrics.addMeteredGlobalValue(ControllerMeter.OUT_OF_RETENTION_SEGMENT_UPLOAD_REJECTED, 1L);
      }
      throw new ControllerApplicationException(LOGGER, String.format(
          "Segment %s of table %s is outside the retention window (%s %s); upload rejected",
          segmentMetadata.getName(), tableConfig.getTableName(), validationConfig.getRetentionTimeValue(),
          validationConfig.getRetentionTimeUnit()),
          Response.Status.FORBIDDEN);
    }
  }

  public static void checkStorageQuota(String segmentName, long tarSegmentSizeInBytes, long untarredSegmentSizeInBytes,
      TableConfig tableConfig,
      StorageQuotaChecker quotaChecker) {
    StorageQuotaChecker.QuotaCheckerResponse response;
    try {
      response = quotaChecker
          .isSegmentStorageWithinQuota(tableConfig, segmentName, tarSegmentSizeInBytes, untarredSegmentSizeInBytes);
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Caught exception while checking the storage quota for segment: %s of table: %s", segmentName,
              tableConfig.getTableName()), Response.Status.INTERNAL_SERVER_ERROR);
    }
    if (!response._isSegmentWithinQuota) {
      QuotaEnforcementMode enforcementMode = quotaChecker.getEnforcementMode(tableConfig);
      if (enforcementMode != QuotaEnforcementMode.ENFORCED) {
        LOGGER.warn("Storage quota check failed for segment: {} of table: {} in {} mode, reason: {}", segmentName,
            tableConfig.getTableName(), enforcementMode, response._reason);
        return;
      }
      throw new ControllerApplicationException(LOGGER,
          String.format("Storage quota check failed for segment: %s of table: %s, reason: %s", segmentName,
              tableConfig.getTableName(), response._reason), Response.Status.FORBIDDEN);
    }
  }
}
