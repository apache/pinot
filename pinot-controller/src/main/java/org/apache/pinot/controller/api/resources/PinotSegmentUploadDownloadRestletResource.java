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
package org.apache.pinot.controller.api.resources;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import io.swagger.annotations.Api;
import io.swagger.annotations.ApiKeyAuthDefinition;
import io.swagger.annotations.ApiOperation;
import io.swagger.annotations.ApiParam;
import io.swagger.annotations.ApiResponse;
import io.swagger.annotations.ApiResponses;
import io.swagger.annotations.Authorization;
import io.swagger.annotations.SecurityDefinition;
import io.swagger.annotations.SwaggerDefinition;
import java.io.BufferedReader;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.ws.rs.Consumes;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.Encoded;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.container.Suspended;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import org.apache.commons.io.Charsets;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ControllerGauge;
import org.apache.pinot.common.metrics.ControllerMeter;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.restlet.resources.EndReplaceSegmentsRequest;
import org.apache.pinot.common.restlet.resources.RevertReplaceSegmentsRequest;
import org.apache.pinot.common.restlet.resources.StartReplaceSegmentsRequest;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.common.utils.FileUploadDownloadClient;
import org.apache.pinot.common.utils.FileUploadDownloadClient.FileUploadType;
import org.apache.pinot.common.utils.TarCompressionUtils;
import org.apache.pinot.common.utils.TarCompressionUtils.ArchiveExtractionLimitException;
import org.apache.pinot.common.utils.TarCompressionUtils.ArchivePathBudget;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.common.utils.UploadedRealtimeSegmentName;
import org.apache.pinot.common.utils.fetcher.SegmentFetcherFactory;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.access.AccessControl;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.access.Authenticate;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.api.upload.SegmentMetadataInfo;
import org.apache.pinot.controller.api.upload.SegmentUploadMetadata;
import org.apache.pinot.controller.api.upload.SegmentUploadSourcePolicy;
import org.apache.pinot.controller.api.upload.SegmentUploadSourcePolicy.Mode;
import org.apache.pinot.controller.api.upload.SegmentValidationUtils;
import org.apache.pinot.controller.api.upload.ZKOperator;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.retention.RetentionManager;
import org.apache.pinot.controller.validation.ResourceUtilizationManager;
import org.apache.pinot.controller.validation.StorageQuotaChecker;
import org.apache.pinot.controller.validation.UtilizationChecker;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.Authorize;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.core.metadata.DefaultMetadataExtractor;
import org.apache.pinot.segment.local.constants.SegmentUploadConstants;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.crypt.PinotCrypter;
import org.apache.pinot.spi.crypt.PinotCrypterFactory;
import org.apache.pinot.spi.filesystem.PinotFS;
import org.apache.pinot.spi.filesystem.PinotFSFactory;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.glassfish.grizzly.http.server.Request;
import org.glassfish.jersey.media.multipart.BodyPart;
import org.glassfish.jersey.media.multipart.FormDataBodyPart;
import org.glassfish.jersey.media.multipart.FormDataMultiPart;
import org.glassfish.jersey.server.ManagedAsync;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.spi.utils.CommonConstants.DATABASE;
import static org.apache.pinot.spi.utils.CommonConstants.SWAGGER_AUTHORIZATION_KEY;


@Api(tags = Constants.SEGMENT_TAG, authorizations = {
    @Authorization(value = SWAGGER_AUTHORIZATION_KEY),
    @Authorization(value = DATABASE)
})
@SwaggerDefinition(securityDefinition = @SecurityDefinition(apiKeyAuthDefinitions = {
    @ApiKeyAuthDefinition(name = HttpHeaders.AUTHORIZATION, in = ApiKeyAuthDefinition.ApiKeyLocation.HEADER,
        key = SWAGGER_AUTHORIZATION_KEY,
        description = "The format of the key is  ```\"Basic <token>\" or \"Bearer <token>\"```"),
    @ApiKeyAuthDefinition(name = DATABASE, in = ApiKeyAuthDefinition.ApiKeyLocation.HEADER, key = DATABASE,
        description = "Database context passed through http header. If no context is provided 'default' database "
            + "context will be considered.")
}))
@Path("/")
public class PinotSegmentUploadDownloadRestletResource {
  private static final Logger LOGGER = LoggerFactory.getLogger(PinotSegmentUploadDownloadRestletResource.class);
  private static final String TMP_DIR_PREFIX = "tmp-";
  private static final String ENCRYPTED_SUFFIX = "_encrypted";
  private static final String ARCHIVE_LIMIT_RESPONSE = "Upload archive exceeds a configured byte, entry, or path limit";

  @Inject
  PinotHelixResourceManager _pinotHelixResourceManager;

  @Inject
  ControllerConf _controllerConf;

  @Inject
  ControllerMetrics _controllerMetrics;

  @Inject
  StorageQuotaChecker _storageQuotaChecker;

  @Inject
  AccessControlFactory _accessControlFactory;

  @Inject
  ResourceUtilizationManager _resourceUtilizationManager;

  @GET
  @Produces(MediaType.APPLICATION_OCTET_STREAM)
  @Path("/segments/{tableName}/{segmentName}")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.DOWNLOAD_SEGMENT)
  @ApiOperation(value = "Download a segment", notes = "Download a segment")
  @TrackInflightRequestMetrics
  @TrackedByGauge(gauge = ControllerGauge.SEGMENT_DOWNLOADS_IN_PROGRESS)
  @Authenticate(AccessType.READ)
  public Response downloadSegment(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "Name of the segment", required = true) @PathParam("segmentName") @Encoded String segmentName,
      @Context HttpHeaders httpHeaders)
      throws Exception {
    tableName = DatabaseUtils.translateTableName(tableName, httpHeaders);
    // Validate data access
    boolean hasDataAccess;
    try {
      AccessControl accessControl = _accessControlFactory.create();
      hasDataAccess = accessControl.hasAccess(tableName, AccessType.READ, httpHeaders, Actions.Table.DOWNLOAD_SEGMENT);
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER,
          "Caught exception while validating access to table: " + tableName, Response.Status.INTERNAL_SERVER_ERROR, e);
    }
    if (!hasDataAccess) {
      throw new ControllerApplicationException(LOGGER, "No data access to table: " + tableName,
          Response.Status.FORBIDDEN);
    }
    segmentName = URIUtils.decode(segmentName);
    URI dataDirURI = ControllerFilePathProvider.getInstance().getDataDirURI();
    Response.ResponseBuilder builder = Response.ok();
    File segmentFile;
    // If the segment file is local, just use it as the return entity; otherwise copy it from remote to local first.
    if (CommonConstants.Segment.LOCAL_SEGMENT_SCHEME.equals(dataDirURI.getScheme())) {
      File dataDir = new File(dataDirURI);
      File tableDir = org.apache.pinot.common.utils.FileUtils.concatAndValidateFile(dataDir, tableName,
          "Invalid table name: %s", tableName);
      segmentFile = org.apache.pinot.common.utils.FileUtils.concatAndValidateFile(tableDir, segmentName,
          "Invalid segment name: %s", segmentName);

      if (!segmentFile.exists()) {
        throw new ControllerApplicationException(LOGGER,
            "Segment " + segmentName + " or table " + tableName + " not found in " + segmentFile.getAbsolutePath(),
            Response.Status.NOT_FOUND);
      }
      String rawTableName = TableNameBuilder.extractRawTableName(tableName);
      long segmentSizeInBytes = segmentFile.length();
      long downloadStartTimeMs = System.currentTimeMillis();
      ResourceUtils.emitPreSegmentDownloadMetrics(_controllerMetrics, rawTableName, segmentSizeInBytes);
      // Streaming the segment file directly from local FS to the output stream to ensure we can capture the metrics
      builder.entity((StreamingOutput) output -> {
        try {
          Files.copy(segmentFile.toPath(), output);
        } finally {
          ResourceUtils.emitPostSegmentDownloadMetrics(_controllerMetrics, rawTableName, downloadStartTimeMs,
              segmentSizeInBytes);
        }
      });
    } else {
      URI remoteSegmentFileURI = URIUtils.getUri(dataDirURI.toString(), tableName, URIUtils.encode(segmentName));
      PinotFS pinotFS = PinotFSFactory.create(dataDirURI.getScheme());
      if (!pinotFS.exists(remoteSegmentFileURI)) {
        throw new ControllerApplicationException(LOGGER,
            "Segment: " + segmentName + " of table: " + tableName + " not found at: " + remoteSegmentFileURI,
            Response.Status.NOT_FOUND);
      }
      File downloadTempDir = ControllerFilePathProvider.getInstance().getFileDownloadTempDir();
      File tableDir = org.apache.pinot.common.utils.FileUtils.concatAndValidateFile(downloadTempDir, tableName,
          "Invalid table name: %s", tableName);
      segmentFile =
          org.apache.pinot.common.utils.FileUtils.concatAndValidateFile(tableDir, segmentName + "-" + UUID.randomUUID(),
              "Invalid segment name: %s", segmentName);
      String rawTableName = TableNameBuilder.extractRawTableName(tableName);
      // Emit metrics related to deep-store download operation
      long downloadStartTimeMs = System.currentTimeMillis();
      long segmentSizeInBytes = segmentFile.length();
      ResourceUtils.emitPreSegmentDownloadMetrics(_controllerMetrics, rawTableName, segmentSizeInBytes);
      pinotFS.copyToLocalFile(remoteSegmentFileURI, segmentFile);
      ResourceUtils.emitPostSegmentDownloadMetrics(_controllerMetrics, rawTableName, downloadStartTimeMs,
          segmentSizeInBytes);

      // Streaming in the tmp file and delete it afterward.
      builder.entity((StreamingOutput) output -> {
        try {
          Files.copy(segmentFile.toPath(), output);
        } finally {
          FileUtils.deleteQuietly(segmentFile);
        }
      });
    }
    builder.header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=" + segmentFile.getName());
    builder.header(HttpHeaders.CONTENT_LENGTH, segmentFile.length());
    return builder.build();
  }

  private SuccessResponse uploadSegment(@Nullable String tableName, TableType tableType,
      @Nullable FormDataMultiPart multiPart, boolean copySegmentToFinalLocation, boolean enableParallelPushProtection,
      boolean allowRefresh, boolean requireMatchingMetadataTable, HttpHeaders headers, Request request) {
    long segmentUploadStartTimeMs = System.currentTimeMillis();
    // TODO: Consider validating the segment name from the header against the actual segment
    extractHttpHeader(headers, CommonConstants.Controller.SEGMENT_NAME_HTTP_HEADER);
    String tableNameInHeader = extractHttpHeader(headers, CommonConstants.Controller.TABLE_NAME_HTTP_HEADER);
    String requestedTableName = resolveRequestedTableName(tableName, tableNameInHeader, tableType, headers);

    String uploadTypeStr = extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.UPLOAD_TYPE);
    String sourceDownloadURIStr = extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.DOWNLOAD_URI);
    String crypterClassNameInHeader = extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.CRYPTER);
    String ingestionDescriptor = extractHttpHeader(headers, CommonConstants.Controller.INGESTION_DESCRIPTOR);

    File tempEncryptedFile = null;
    File tempDecryptedFile = null;
    File tempSegmentDir = null;
    // The downloadUri for putting into segment zk metadata
    String segmentDownloadURIStr = sourceDownloadURIStr;
    try {
      ControllerFilePathProvider provider = ControllerFilePathProvider.getInstance();
      String tempFileName = TMP_DIR_PREFIX + UUID.randomUUID();
      tempEncryptedFile = new File(provider.getFileUploadTempDir(), tempFileName + ENCRYPTED_SUFFIX);
      tempDecryptedFile = new File(provider.getFileUploadTempDir(), tempFileName);
      tempSegmentDir = new File(provider.getUntarredFileTempDir(), tempFileName);

      boolean uploadedSegmentIsEncrypted = StringUtils.isNotEmpty(crypterClassNameInHeader);
      FileUploadType uploadType = getUploadType(uploadTypeStr);
      File destFile = uploadedSegmentIsEncrypted ? tempEncryptedFile : tempDecryptedFile;
      long segmentSizeInBytes;
      switch (uploadType) {
        case SEGMENT:
          if (multiPart == null) {
            throw new ControllerApplicationException(LOGGER,
                "Segment file (as multipart/form-data) is required for SEGMENT upload mode",
                Response.Status.BAD_REQUEST);
          }
          if (!copySegmentToFinalLocation && StringUtils.isEmpty(sourceDownloadURIStr)) {
            throw new ControllerApplicationException(LOGGER,
                "Source download URI is required in header field 'DOWNLOAD_URI' if segment should not be copied to "
                    + "the deep store",
                Response.Status.BAD_REQUEST);
          }
          createSegmentFileFromMultipart(multiPart, destFile);
          segmentSizeInBytes = destFile.length();
          break;
        case URI:
          if (StringUtils.isEmpty(sourceDownloadURIStr)) {
            throw new ControllerApplicationException(LOGGER,
                "Source download URI is required in header field 'DOWNLOAD_URI' for URI upload mode",
                Response.Status.BAD_REQUEST);
          }
          if (requestedTableName != null) {
            ResourceUtils.checkPermissionAndAccess(requestedTableName, request, headers, AccessType.CREATE,
                Actions.Table.UPLOAD_SEGMENT, _accessControlFactory, LOGGER);
          }
          URI source = validateSource(provider, sourceDownloadURIStr, requestedTableName,
              copySegmentToFinalLocation ? Mode.URI_COPY : Mode.URI_REFERENCE);
          sourceDownloadURIStr = source.toString();
          segmentDownloadURIStr = sourceDownloadURIStr;
          fetchUploadSource(source, destFile);
          segmentSizeInBytes = destFile.length();
          break;
        case METADATA:
          if (multiPart == null) {
            throw new ControllerApplicationException(LOGGER,
                "Segment metadata file (as multipart/form-data) is required for METADATA upload mode",
                Response.Status.BAD_REQUEST);
          }
          if (StringUtils.isEmpty(sourceDownloadURIStr)) {
            throw new ControllerApplicationException(LOGGER,
                "Source download URI is required in header field 'DOWNLOAD_URI' for METADATA upload mode",
                Response.Status.BAD_REQUEST);
          }
          // override copySegmentToFinalLocation if override provided in headers:COPY_SEGMENT_TO_DEEP_STORE
          // else set to false for backward compatibility
          String copySegmentToDeepStore =
              extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.COPY_SEGMENT_TO_DEEP_STORE);
          copySegmentToFinalLocation = Boolean.parseBoolean(copySegmentToDeepStore);
          createSegmentFileFromMultipart(multiPart, destFile);
          segmentSizeInBytes = -1;
          break;
        default:
          throw new ControllerApplicationException(LOGGER, "Unsupported upload type: " + uploadType,
              Response.Status.BAD_REQUEST);
      }

      if (uploadedSegmentIsEncrypted) {
        decryptFile(crypterClassNameInHeader, tempEncryptedFile, tempDecryptedFile);
      }

      SegmentMetadata segmentMetadata = getSegmentMetadata(tempDecryptedFile, tempSegmentDir, uploadType);

      // Fetch segment name
      String segmentName = segmentMetadata.getName();

      String rawTableName = resolveDestinationTableName(requestedTableName, segmentMetadata.getTableName(), tableType,
          headers, requireMatchingMetadataTable);
      String tableNameWithType = TableNameBuilder.forType(tableType).tableNameWithType(rawTableName);

      // The v1 endpoints are authorized at cluster scope before segment extraction because tableName is optional.
      // Re-authorize all variants against the canonical destination so no AccessControl implementation can permit a
      // different table through cluster-level CREATE access or database-header translation.
      ResourceUtils.checkPermissionAndAccess(rawTableName, request, headers, AccessType.CREATE,
          Actions.Table.UPLOAD_SEGMENT, _accessControlFactory, LOGGER);

      if (uploadType == FileUploadType.METADATA) {
        URI source = validateMetadataSource(provider, sourceDownloadURIStr, rawTableName,
            tableNameWithType, segmentName, copySegmentToFinalLocation);
        sourceDownloadURIStr = source.toString();
        segmentDownloadURIStr = sourceDownloadURIStr;
        segmentSizeInBytes = SegmentValidationUtils.getSegmentSizeFromFile(source);
      } else if (uploadType == FileUploadType.SEGMENT && !copySegmentToFinalLocation) {
        segmentDownloadURIStr =
            validateSource(provider, sourceDownloadURIStr, rawTableName, Mode.SEGMENT_REFERENCE).toString();
      }

      if (UploadedRealtimeSegmentName.isUploadedRealtimeSegmentName(segmentName) && tableType != TableType.REALTIME) {
        throw new ControllerApplicationException(LOGGER, "Cannot upload segment: " + segmentName
            + " to OFFLINE table as this format is reserved for uploaded real-time segment",
            Response.Status.BAD_REQUEST);
      }

      String clientAddress = InetAddress.getByName(request.getRemoteAddr()).getHostName();
      LOGGER.info("Processing upload request for segment: {} of table: {} with upload type: {} from client: {}, "
          + "ingestion descriptor: {}", segmentName, tableNameWithType, uploadType, clientAddress, ingestionDescriptor);

      // Validate segment
      TableConfig tableConfig = _pinotHelixResourceManager.getTableConfig(tableNameWithType);
      if (tableConfig == null) {
        throw new ControllerApplicationException(LOGGER, "Failed to find table: " + tableNameWithType,
            Response.Status.BAD_REQUEST);
      }
      ResourceUtils.checkMaterializedViewWrite(tableNameWithType, tableConfig, headers, _pinotHelixResourceManager,
          _accessControlFactory, LOGGER);
      if (tableConfig.getIngestionConfig() == null || tableConfig.getIngestionConfig().isSegmentTimeValueCheck()) {
        SegmentValidationUtils.validateTimeInterval(segmentMetadata, tableConfig);
      }
      SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(segmentMetadata, tableConfig);
      SegmentValidationUtils.rejectUploadIfOutOfRetention(segmentMetadata, tableConfig, System.currentTimeMillis(),
          _controllerConf.isSegmentUploadRejectOutOfRetention(), _controllerMetrics);
      long untarredSegmentSizeInBytes;
      if (uploadType == FileUploadType.METADATA && segmentSizeInBytes > 0) {
        // TODO: Include the untarred segment size when using the METADATA push rest API. Currently we can only use the
        //       tarred segment size as an approximation.
        untarredSegmentSizeInBytes = segmentSizeInBytes;
      } else {
        untarredSegmentSizeInBytes = FileUtils.sizeOfDirectory(tempSegmentDir);
      }
      SegmentValidationUtils.checkStorageQuota(segmentName, segmentSizeInBytes, untarredSegmentSizeInBytes, tableConfig,
          _storageQuotaChecker);

      // Perform resource utilization checks
      UtilizationChecker.CheckResult isResourceUtilizationWithinLimits =
          _resourceUtilizationManager.isResourceUtilizationWithinLimits(tableNameWithType,
              UtilizationChecker.CheckPurpose.OFFLINE_SEGMENT_UPLOAD);
      if (isResourceUtilizationWithinLimits == UtilizationChecker.CheckResult.FAIL) {
        _controllerMetrics.setOrUpdateTableGauge(tableNameWithType, ControllerGauge.RESOURCE_UTILIZATION_LIMIT_EXCEEDED,
            1L);
        throw new ControllerApplicationException(LOGGER,
            String.format("Resource utilization limit exceeded for table: %s, rejecting upload for segment: %s",
                tableNameWithType,
                segmentName),
            Response.Status.FORBIDDEN);
      } else if (isResourceUtilizationWithinLimits == UtilizationChecker.CheckResult.UNDETERMINED) {
        LOGGER.warn(
            "Resource utilization status could not be determined for table: {}. Will allow segment upload to "
                + "proceed.",
            tableNameWithType);
      }
      _controllerMetrics.setOrUpdateTableGauge(tableNameWithType, ControllerGauge.RESOURCE_UTILIZATION_LIMIT_EXCEEDED,
          0L);

      // Encrypt segment
      String crypterNameInTableConfig = tableConfig.getValidationConfig().getCrypterClassName();
      Pair<String, File> encryptionInfo =
          encryptSegmentIfNeeded(tempDecryptedFile, tempEncryptedFile, uploadedSegmentIsEncrypted,
              crypterClassNameInHeader, crypterNameInTableConfig, segmentName, tableNameWithType);

      String crypterName = encryptionInfo.getLeft();
      File segmentFile = encryptionInfo.getRight();

      // Update download URI if controller is responsible for moving the segment to the deep store
      URI finalSegmentLocationURI = null;
      if (copySegmentToFinalLocation) {
        URI dataDirURI = provider.getDataDirURI();
        String dataDirPath = dataDirURI.toString();
        String encodedSegmentName = URIUtils.encode(segmentName);
        String finalSegmentLocationPath = URIUtils.getPath(dataDirPath, rawTableName, encodedSegmentName);
        if (dataDirURI.getScheme().equalsIgnoreCase(CommonConstants.Segment.LOCAL_SEGMENT_SCHEME)) {
          segmentDownloadURIStr = URIUtils.getPath(provider.getVip(), "segments", rawTableName, encodedSegmentName);
        } else {
          segmentDownloadURIStr = finalSegmentLocationPath;
        }
        finalSegmentLocationURI = URIUtils.getUri(finalSegmentLocationPath);
      }
      LOGGER.info("Registering segment: {} of table: {} (copy to deep store: {})",
          segmentName, tableNameWithType, copySegmentToFinalLocation);

      ZKOperator zkOperator = new ZKOperator(_pinotHelixResourceManager, _controllerConf, _controllerMetrics);
      zkOperator.completeSegmentOperations(tableConfig, segmentMetadata, uploadType, finalSegmentLocationURI,
          segmentFile, sourceDownloadURIStr, segmentDownloadURIStr, crypterName, segmentSizeInBytes,
          enableParallelPushProtection, allowRefresh, headers);
      return new SuccessResponse("Successfully uploaded segment: " + segmentName + " of table: " + tableNameWithType);
    } catch (WebApplicationException e) {
      throw e;
    } catch (Exception e) {
      _controllerMetrics.addMeteredGlobalValue(ControllerMeter.CONTROLLER_SEGMENT_UPLOAD_ERROR, 1L);
      _controllerMetrics.addMeteredTableValue(tableName, ControllerMeter.CONTROLLER_TABLE_SEGMENT_UPLOAD_ERROR, 1L);
      throw new ControllerApplicationException(LOGGER, "Exception while uploading segment: " + e.getMessage(),
          Response.Status.INTERNAL_SERVER_ERROR, e);
    } finally {
      FileUtils.deleteQuietly(tempEncryptedFile);
      FileUtils.deleteQuietly(tempDecryptedFile);
      FileUtils.deleteQuietly(tempSegmentDir);
      cleanupMultiPart(multiPart);
    }
  }

  private SuccessResponse uploadReingestedSegment(String tableName, FormDataMultiPart multiPart, HttpHeaders headers,
      Request request) {
    String rawTableName = normalizeTableName(tableName, TableType.REALTIME, headers, "request tableName");
    String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(rawTableName);

    // TODO: Consider validating the segment name and table name from the header against the actual segment
    extractHttpHeader(headers, CommonConstants.Controller.SEGMENT_NAME_HTTP_HEADER);
    extractHttpHeader(headers, CommonConstants.Controller.TABLE_NAME_HTTP_HEADER);

    String uploadTypeStr = extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.UPLOAD_TYPE);
    if (!FileUploadType.METADATA.name().equals(uploadTypeStr)) {
      throw new ControllerApplicationException(LOGGER, "Reingestion upload type must be METADATA",
          Response.Status.BAD_REQUEST);
    }
    String sourceDownloadURIStr = extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.DOWNLOAD_URI);
    if (StringUtils.isEmpty(sourceDownloadURIStr)) {
      throw new ControllerApplicationException(LOGGER, "Source download URI is required", Response.Status.BAD_REQUEST);
    }
    String copySegmentToDeepStore =
        extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.COPY_SEGMENT_TO_DEEP_STORE);
    if (!Boolean.parseBoolean(copySegmentToDeepStore)) {
      throw new ControllerApplicationException(LOGGER, "COPY_SEGMENT_TO_DEEP_STORE must be true for reingestion upload",
          Response.Status.BAD_REQUEST);
    }

    File tempTarFile = null;
    File tempSegmentDir = null;
    try {
      ResourceUtils.checkMaterializedViewWrite(realtimeTableName, headers, _pinotHelixResourceManager,
          _accessControlFactory, LOGGER);
      ControllerFilePathProvider provider = ControllerFilePathProvider.getInstance();
      String tempFileName = TMP_DIR_PREFIX + UUID.randomUUID();
      tempTarFile = new File(provider.getFileUploadTempDir(), tempFileName);
      tempSegmentDir = new File(provider.getUntarredFileTempDir(), tempFileName);

      createSegmentFileFromMultipart(multiPart, tempTarFile);
      SegmentMetadata segmentMetadata = getSegmentMetadata(tempTarFile, tempSegmentDir, FileUploadType.METADATA);
      String segmentName = segmentMetadata.getName();

      String clientAddress = InetAddress.getByName(request.getRemoteAddr()).getHostName();
      // The authorization filter checks UPLOAD_SEGMENT against the request's tableName before dispatch.
      URI source = validateSource(provider, sourceDownloadURIStr, rawTableName, Mode.METADATA_COPY);
      LOGGER.info("Processing upload request for reingested segment: {} of table: {} from client: {}", segmentName,
          realtimeTableName, clientAddress);

      // Update download URI if controller is responsible for moving the segment to the deep store
      URI dataDirURI = provider.getDataDirURI();
      String dataDirPath = dataDirURI.toString();
      String encodedSegmentName = URIUtils.encode(segmentName);
      String finalSegmentLocationPath = URIUtils.getPath(dataDirPath, rawTableName, encodedSegmentName);
      String segmentDownloadURIStr;
      if (dataDirURI.getScheme().equalsIgnoreCase(CommonConstants.Segment.LOCAL_SEGMENT_SCHEME)) {
        segmentDownloadURIStr = URIUtils.getPath(provider.getVip(), "segments", rawTableName, encodedSegmentName);
      } else {
        segmentDownloadURIStr = finalSegmentLocationPath;
      }
      URI finalSegmentLocationURI = URIUtils.getUri(finalSegmentLocationPath);
      LOGGER.info("Using segment download URI: {} for reingested segment: {} of table: {}", segmentDownloadURIStr,
          segmentName, realtimeTableName);

      ZKOperator zkOperator = new ZKOperator(_pinotHelixResourceManager, _controllerConf, _controllerMetrics);
      zkOperator.completeReingestedSegmentOperations(realtimeTableName, segmentMetadata, finalSegmentLocationURI,
          source, segmentDownloadURIStr);

      return new SuccessResponse(
          "Successfully uploaded reingested segment: " + segmentName + " of table: " + realtimeTableName);
    } catch (WebApplicationException e) {
      throw e;
    } catch (Exception e) {
      _controllerMetrics.addMeteredGlobalValue(ControllerMeter.CONTROLLER_SEGMENT_UPLOAD_ERROR, 1L);
      _controllerMetrics.addMeteredTableValue(tableName, ControllerMeter.CONTROLLER_TABLE_SEGMENT_UPLOAD_ERROR, 1L);
      throw new ControllerApplicationException(LOGGER,
          "Exception while uploading reingested segment: " + e.getMessage(), Response.Status.INTERNAL_SERVER_ERROR, e);
    } finally {
      FileUtils.deleteQuietly(tempTarFile);
      FileUtils.deleteQuietly(tempSegmentDir);
      cleanupMultiPart(multiPart);
    }
  }

  // Method used to update a list of segments in batch mode with the METADATA upload type.
  private SuccessResponse uploadSegments(String tableName, TableType tableType, FormDataMultiPart multiPart,
      boolean enableParallelPushProtection, boolean allowRefresh, HttpHeaders headers, Request request) {
    long segmentsUploadStartTimeMs = System.currentTimeMillis();
    String rawTableName = normalizeTableName(tableName, tableType, headers, "request tableName");
    if (rawTableName == null) {
      throw new ControllerApplicationException(LOGGER, "tableName is required for batch segment upload",
          Response.Status.BAD_REQUEST);
    }
    String tableNameInHeader = normalizeTableName(
        extractHttpHeader(headers, CommonConstants.Controller.TABLE_NAME_HTTP_HEADER), tableType, headers,
        CommonConstants.Controller.TABLE_NAME_HTTP_HEADER + " header");
    validateMatchingTableName(rawTableName, tableNameInHeader,
        CommonConstants.Controller.TABLE_NAME_HTTP_HEADER + " header");
    String tableNameWithType = TableNameBuilder.forType(tableType).tableNameWithType(rawTableName);

    ResourceUtils.checkPermissionAndAccess(rawTableName, request, headers, AccessType.CREATE,
        Actions.Table.UPLOAD_SEGMENT, _accessControlFactory, LOGGER);

    TableConfig tableConfig = _pinotHelixResourceManager.getTableConfig(tableNameWithType);
    if (tableConfig == null) {
      throw new ControllerApplicationException(LOGGER, "Failed to fetch table config for table: " + tableNameWithType,
          Response.Status.BAD_REQUEST);
    }
    ResourceUtils.checkMaterializedViewWrite(tableNameWithType, tableConfig, headers, _pinotHelixResourceManager,
        _accessControlFactory, LOGGER);

    String clientAddress;
    try {
      clientAddress = InetAddress.getByName(request.getRemoteAddr()).getHostName();
    } catch (UnknownHostException e) {
      throw new ControllerApplicationException(LOGGER, "Failed to resolve hostname from input request",
          Response.Status.BAD_REQUEST, e);
    }

    String uploadTypeStr = extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.UPLOAD_TYPE);
    FileUploadType uploadType = getUploadType(uploadTypeStr);
    if (!FileUploadType.METADATA.equals(uploadType)) {
      throw new ControllerApplicationException(LOGGER, "Unsupported upload type: " + uploadTypeStr,
          Response.Status.BAD_REQUEST);
    }

    String crypterClassNameInHeader = extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.CRYPTER);
    String ingestionDescriptor = extractHttpHeader(headers, CommonConstants.Controller.INGESTION_DESCRIPTOR);
    ControllerFilePathProvider provider = ControllerFilePathProvider.getInstance();
    List<SegmentUploadMetadata> segmentUploadMetadataList = new ArrayList<>();
    List<File> tempFiles = new ArrayList<>();
    List<String> segmentNames = new ArrayList<>();

    try {
      ArchivePathBudget pathBudget = newArchivePathBudget();
      Map<String, SegmentMetadataInfo> segmentsMetadataInfoMap =
          createSegmentsMetadataInfoMap(multiPart, tempFiles, _controllerConf, pathBudget);
      LOGGER.info("Uploading segments in batch mode of size: {}", segmentsMetadataInfoMap.size());
      boolean copySegmentToFinalLocation = Boolean.parseBoolean(
          extractHttpHeader(headers, FileUploadDownloadClient.CustomHeaders.COPY_SEGMENT_TO_DEEP_STORE));
      Map<String, URI> validatedSources = new HashMap<>();
      for (Map.Entry<String, SegmentMetadataInfo> entry : segmentsMetadataInfoMap.entrySet()) {
        validatedSources.put(entry.getKey(),
            validateMetadataSource(provider, entry.getValue().getSegmentDownloadURI(), rawTableName,
                tableNameWithType, entry.getKey(), copySegmentToFinalLocation));
      }
      int entryCount = 0;
      for (Map.Entry<String, SegmentMetadataInfo> entry : segmentsMetadataInfoMap.entrySet()) {
        String segmentName = entry.getKey();
        SegmentMetadataInfo segmentMetadataInfo = entry.getValue();
        segmentNames.add(segmentName);
        File tempEncryptedFile;
        File tempDecryptedFile;
        File tempSegmentDir;
        URI source = validatedSources.get(segmentName);
        String sourceDownloadURIStr = source.toString();
        // The downloadUri for putting into segment zk metadata
        String segmentDownloadURIStr = sourceDownloadURIStr;

        String tempFileName = TMP_DIR_PREFIX + UUID.randomUUID();
        tempEncryptedFile = new File(provider.getFileUploadTempDir(), tempFileName + ENCRYPTED_SUFFIX);
        tempFiles.add(tempEncryptedFile);
        tempDecryptedFile = new File(provider.getFileUploadTempDir(), tempFileName);
        tempFiles.add(tempDecryptedFile);
        tempSegmentDir = new File(provider.getUntarredFileTempDir(), tempFileName);
        tempFiles.add(tempSegmentDir);

        boolean encryptSegment = StringUtils.isNotEmpty(crypterClassNameInHeader);
        File destFile = encryptSegment ? tempEncryptedFile : tempDecryptedFile;
        createSegmentFileFromSegmentMetadataInfo(segmentMetadataInfo, destFile);
        if (encryptSegment) {
          decryptFile(crypterClassNameInHeader, tempEncryptedFile, tempDecryptedFile);
        }

        SegmentMetadata segmentMetadata = getSegmentMetadata(tempDecryptedFile, tempSegmentDir, uploadType, pathBudget);
        String segmentMetadataTableName =
            normalizeTableName(segmentMetadata.getTableName(), tableType, headers, "segment metadata table name");
        validateMatchingTableName(rawTableName, segmentMetadataTableName, "segment metadata table name");
        LOGGER.info("Processing upload request for segment: {} of table: {} with upload type: {} from client: {}, "
                + "ingestion descriptor: {}", segmentName, tableNameWithType, uploadType, clientAddress,
            ingestionDescriptor);

        // Validate segment
        if (tableConfig.getIngestionConfig() == null || tableConfig.getIngestionConfig().isSegmentTimeValueCheck()) {
          SegmentValidationUtils.validateTimeInterval(segmentMetadata, tableConfig);
        }
        SegmentValidationUtils.validateUpsertSegmentPartitionMetadata(segmentMetadata, tableConfig);
        // TODO: Include the un-tarred segment size when using the METADATA push rest API. Currently we can only use the
        //  tarred segment size as an approximation.
        long segmentSizeInBytes = SegmentValidationUtils.getSegmentSizeFromFile(source);
        if (segmentSizeInBytes > 0) {
          // Only check storage quota when segment size is available
          SegmentValidationUtils.checkStorageQuota(segmentName, segmentSizeInBytes, segmentSizeInBytes, tableConfig,
              _storageQuotaChecker);
        } else {
          LOGGER.warn("Skipping storage quota check for segment: {} of table: {} as segment size is unavailable",
              segmentName, tableNameWithType);
        }

        // Encrypt segment
        String crypterNameInTableConfig = tableConfig.getValidationConfig().getCrypterClassName();
        Pair<String, File> encryptionInfo =
            encryptSegmentIfNeeded(tempDecryptedFile, tempEncryptedFile, encryptSegment, crypterClassNameInHeader,
                crypterNameInTableConfig, segmentName, tableNameWithType);
        File segmentFile = encryptionInfo.getRight();

        // Update download URI if controller is responsible for moving the segment to the deep store
        URI finalSegmentLocationURI = null;
        if (copySegmentToFinalLocation) {
          URI dataDirURI = provider.getDataDirURI();
          String dataDirPath = dataDirURI.toString();
          String encodedSegmentName = URIUtils.encode(segmentName);
          String finalSegmentLocationPath = URIUtils.getPath(dataDirPath, rawTableName, encodedSegmentName);
          if (dataDirURI.getScheme().equalsIgnoreCase(CommonConstants.Segment.LOCAL_SEGMENT_SCHEME)) {
            segmentDownloadURIStr = URIUtils.getPath(provider.getVip(), "segments", rawTableName, encodedSegmentName);
          } else {
            segmentDownloadURIStr = finalSegmentLocationPath;
          }
          finalSegmentLocationURI = URIUtils.getUri(finalSegmentLocationPath);
        }
        SegmentUploadMetadata segmentUploadMetadata =
            new SegmentUploadMetadata(segmentDownloadURIStr, sourceDownloadURIStr, finalSegmentLocationURI,
                segmentSizeInBytes, segmentMetadata, encryptionInfo);
        segmentUploadMetadataList.add(segmentUploadMetadata);
        LOGGER.info("Registering segment: {} of table: {} (copy to deep store: {})",
            segmentName, tableNameWithType, copySegmentToFinalLocation);
        // complete segment operations for all the segments
        if (++entryCount == segmentsMetadataInfoMap.size()) {
          ZKOperator zkOperator = new ZKOperator(_pinotHelixResourceManager, _controllerConf, _controllerMetrics);
          zkOperator.completeSegmentsOperations(tableConfig, uploadType, enableParallelPushProtection,
              allowRefresh, headers, segmentUploadMetadataList);
        }
      }
    } catch (Exception e) {
      _controllerMetrics.addMeteredGlobalValue(ControllerMeter.CONTROLLER_SEGMENT_UPLOAD_ERROR,
          segmentUploadMetadataList.size());
      _controllerMetrics.addMeteredTableValue(tableName, ControllerMeter.CONTROLLER_TABLE_SEGMENT_UPLOAD_ERROR,
          segmentUploadMetadataList.size());
      if (e instanceof WebApplicationException) {
        if (((WebApplicationException) e).getResponse().getStatus()
            == Response.Status.FORBIDDEN.getStatusCode()) {
          LOGGER.error("Segment upload forbidden for segments: {} of table: {}",
              segmentNames, tableNameWithType);
        }
        throw (WebApplicationException) e;
      } else {
        throw new ControllerApplicationException(LOGGER,
            "Exception while processing segments to upload: " + e.getMessage(), Response.Status.INTERNAL_SERVER_ERROR,
            e);
      }
    } finally {
      cleanupTempFiles(tempFiles);
      cleanupMultiPart(multiPart);
    }

    return new SuccessResponse(String.format("Successfully uploaded segments: %s of table: %s in %s ms",
        segmentNames, tableNameWithType, System.currentTimeMillis() - segmentsUploadStartTimeMs));
  }

  private void cleanupTempFiles(List<File> tempFiles) {
    for (File tempFile : tempFiles) {
      FileUtils.deleteQuietly(tempFile);
    }
  }

  /// Releases the temporary files Jersey spilled the multipart body into. Safe to call more than once, and safe on the
  /// paths where the request carried no multipart body at all.
  @VisibleForTesting
  static void cleanupMultiPart(@Nullable FormDataMultiPart multiPart) {
    if (multiPart == null) {
      return;
    }
    try {
      multiPart.cleanup();
    } catch (Exception e) {
      // Never let cleanup mask the outcome of the request it belongs to.
      LOGGER.warn("Caught exception while cleaning up the multipart request", e);
    }
  }

  @VisibleForTesting
  static String resolveDestinationTableName(@Nullable String requestTableName, @Nullable String headerTableName,
      @Nullable String metadataTableName, TableType tableType, HttpHeaders headers,
      boolean requireMatchingMetadataTable) {
    String requestedTableName = resolveRequestedTableName(requestTableName, headerTableName, tableType, headers);
    return resolveDestinationTableName(requestedTableName, metadataTableName, tableType, headers,
        requireMatchingMetadataTable);
  }

  @Nullable
  private static String resolveRequestedTableName(@Nullable String requestTableName, @Nullable String headerTableName,
      TableType tableType, HttpHeaders headers) {
    String normalizedRequestTable = normalizeTableName(requestTableName, tableType, headers, "request tableName");
    String normalizedHeaderTable = normalizeTableName(headerTableName, tableType, headers,
        CommonConstants.Controller.TABLE_NAME_HTTP_HEADER + " header");
    String destinationTable = normalizedRequestTable != null ? normalizedRequestTable
        : normalizedHeaderTable;
    if (destinationTable != null) {
      validateMatchingTableName(destinationTable, normalizedHeaderTable,
          CommonConstants.Controller.TABLE_NAME_HTTP_HEADER + " header");
    }
    return destinationTable;
  }

  private static String resolveDestinationTableName(@Nullable String requestedTableName,
      @Nullable String metadataTableName, TableType tableType, HttpHeaders headers,
      boolean requireMatchingMetadataTable) {
    String normalizedMetadataTable = null;
    if (requireMatchingMetadataTable || requestedTableName == null) {
      normalizedMetadataTable =
          normalizeTableName(metadataTableName, tableType, headers, "segment metadata table name");
    }
    String destinationTable = requestedTableName != null ? requestedTableName : normalizedMetadataTable;
    if (destinationTable == null) {
      throw new ControllerApplicationException(LOGGER,
          "Table name is required in the request, " + CommonConstants.Controller.TABLE_NAME_HTTP_HEADER
              + " header, or segment metadata",
          Response.Status.BAD_REQUEST);
    }

    if (requireMatchingMetadataTable) {
      validateMatchingTableName(destinationTable, normalizedMetadataTable, "segment metadata table name");
    }
    return destinationTable;
  }

  @Nullable
  private static String normalizeTableName(@Nullable String tableName, TableType tableType, HttpHeaders headers,
      String source) {
    if (tableName == null) {
      return null;
    }
    if (StringUtils.isBlank(tableName)) {
      throw new ControllerApplicationException(LOGGER, "Invalid " + source + ": table name must not be blank",
          Response.Status.BAD_REQUEST);
    }
    try {
      TableType tableTypeFromName = TableNameBuilder.getTableTypeFromTableName(tableName);
      if (tableTypeFromName != null && tableTypeFromName != tableType) {
        throw new IllegalArgumentException(
            String.format("Table name: %s does not match table type: %s", tableName, tableType));
      }
      return DatabaseUtils.translateTableName(TableNameBuilder.extractRawTableName(tableName), headers);
    } catch (RuntimeException e) {
      throw new ControllerApplicationException(LOGGER, "Invalid " + source + ": " + e.getMessage(),
          Response.Status.BAD_REQUEST, e);
    }
  }

  private static void validateMatchingTableName(String destinationTable, @Nullable String suppliedTable,
      String source) {
    if (suppliedTable != null && !destinationTable.equals(suppliedTable)) {
      throw new ControllerApplicationException(LOGGER,
          String.format("%s '%s' does not match destination table '%s'", source, suppliedTable, destinationTable),
          Response.Status.BAD_REQUEST);
    }
  }

  @Nullable
  private String extractHttpHeader(HttpHeaders headers, String name) {
    String value = headers.getHeaderString(name);
    if (value != null) {
      LOGGER.info("HTTP Header: {} is: {}", name, value);
    }
    return value;
  }

  @VisibleForTesting
  Pair<String, File> encryptSegmentIfNeeded(File tempDecryptedFile, File tempEncryptedFile,
      boolean isUploadedSegmentEncrypted, String crypterUsedInUploadedSegment, String crypterClassNameInTableConfig,
      String segmentName, String tableNameWithType) {

    boolean segmentNeedsEncryption = StringUtils.isNotEmpty(crypterClassNameInTableConfig);

    // form the output
    File finalSegmentFile =
        (isUploadedSegmentEncrypted || segmentNeedsEncryption) ? tempEncryptedFile : tempDecryptedFile;
    String crypterClassName = StringUtils.isEmpty(crypterClassNameInTableConfig) ? crypterUsedInUploadedSegment
        : crypterClassNameInTableConfig;
    ImmutablePair<String, File> out = ImmutablePair.of(crypterClassName, finalSegmentFile);

    if (!segmentNeedsEncryption) {
      return out;
    }

    if (isUploadedSegmentEncrypted && !crypterClassNameInTableConfig.equals(crypterUsedInUploadedSegment)) {
      throw new ControllerApplicationException(LOGGER, String.format(
          "Uploaded segment is encrypted with '%s' while table config requires '%s' as crypter "
              + "(segment name = '%s', table name = '%s').", crypterUsedInUploadedSegment,
          crypterClassNameInTableConfig, segmentName, tableNameWithType), Response.Status.INTERNAL_SERVER_ERROR);
    }

    // encrypt segment
    PinotCrypter pinotCrypter = PinotCrypterFactory.create(crypterClassNameInTableConfig);
    LOGGER.info("Using crypter class '{}' for encrypting '{}' to '{}' (segment name = '{}', table name = '{}').",
        crypterClassNameInTableConfig, tempDecryptedFile, tempEncryptedFile, segmentName, tableNameWithType);
    pinotCrypter.encrypt(tempDecryptedFile, tempEncryptedFile);

    return out;
  }

  private URI validateSource(ControllerFilePathProvider provider, @Nullable String source,
      @Nullable String rawTableName, Mode mode) {
    if (StringUtils.isEmpty(source)) {
      throw new ControllerApplicationException(LOGGER, "DOWNLOAD_URI is required", Response.Status.BAD_REQUEST);
    }
    try {
      SegmentUploadSourcePolicy policy = new SegmentUploadSourcePolicy(provider.getDataDirURI(),
          _controllerConf.getSegmentUploadAllowedSources(rawTableName));
      return policy.validate(new URI(source), rawTableName, mode);
    } catch (IllegalArgumentException | URISyntaxException e) {
      LOGGER.debug("Could not validate segment upload source: {}", e.getClass().getSimpleName());
      throw new ControllerApplicationException(LOGGER, "Segment upload source URI is not allowed; check "
          + ControllerConf.SEGMENT_UPLOAD_ALLOWED_SOURCES, Response.Status.BAD_REQUEST);
    }
  }

  private URI validateMetadataSource(ControllerFilePathProvider provider,
      @Nullable String source, String rawTableName, String tableNameWithType, String segmentName, boolean copy) {
    // A minion can refresh the metadata of a segment that already uses the controller's download URL.
    if (!copy && provider.getDataDirURI().getScheme().equals(CommonConstants.Segment.LOCAL_SEGMENT_SCHEME)) {
      String controllerUrl =
          URIUtils.getPath(provider.getVip(), "segments", rawTableName, URIUtils.encode(segmentName));
      if (controllerUrl.equals(source)) {
        SegmentZKMetadata existing = _pinotHelixResourceManager.getSegmentZKMetadata(tableNameWithType, segmentName);
        if (existing != null && controllerUrl.equals(existing.getDownloadUrl())) {
          return URI.create(controllerUrl);
        }
      }
    }
    return validateSource(provider, source, rawTableName, copy ? Mode.METADATA_COPY : Mode.METADATA_REFERENCE);
  }

  private static void fetchUploadSource(URI source, File destination) {
    try {
      SegmentFetcherFactory.fetchSegmentToLocalForUpload(source, destination);
    } catch (IllegalArgumentException e) {
      throw new ControllerApplicationException(LOGGER, "Segment upload source URI is not allowed",
          Response.Status.BAD_REQUEST);
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, "Could not download segment from source",
          Response.Status.INTERNAL_SERVER_ERROR);
    }
  }

  private ArchivePathBudget newArchivePathBudget() {
    return new ArchivePathBudget(_controllerConf.getSegmentUploadArchiveMaxPathDepth(),
        _controllerConf.getSegmentUploadArchiveMaxEntryNameLength(),
        _controllerConf.getSegmentUploadArchiveMaxPathWork());
  }

  @VisibleForTesting
  SegmentMetadata getSegmentMetadata(File archive, File tempSegmentDir, FileUploadType uploadType)
      throws Exception {
    return getSegmentMetadata(archive, tempSegmentDir, uploadType, newArchivePathBudget());
  }

  private SegmentMetadata getSegmentMetadata(File archive, File tempSegmentDir, FileUploadType uploadType,
      ArchivePathBudget pathBudget)
      throws Exception {
    boolean metadataOnly = uploadType == FileUploadType.METADATA;
    long maxExpandedBytes = metadataOnly ? _controllerConf.getSegmentUploadMetadataMaxExpandedBytes()
        : _controllerConf.getSegmentUploadArchiveMaxExpandedBytes();
    int maxEntries = metadataOnly ? _controllerConf.getSegmentUploadMetadataMaxEntries()
        : _controllerConf.getSegmentUploadArchiveMaxEntries();
    try {
      return new DefaultMetadataExtractor().extractMetadata(archive, tempSegmentDir, maxExpandedBytes, maxEntries,
          pathBudget);
    } catch (ArchiveExtractionLimitException e) {
      throw archiveLimitExceeded(e);
    }
  }

  private static ControllerApplicationException archiveLimitExceeded(ArchiveExtractionLimitException e) {
    return new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.REQUEST_ENTITY_TOO_LARGE);
  }

  private void decryptFile(String crypterClassName, File tempEncryptedFile, File tempDecryptedFile) {
    PinotCrypter pinotCrypter = PinotCrypterFactory.create(crypterClassName);
    LOGGER.info("Using crypter class {} for decrypting {} to {}", pinotCrypter.getClass().getName(), tempEncryptedFile,
        tempDecryptedFile);
    pinotCrypter.decrypt(tempEncryptedFile, tempDecryptedFile);
  }

  @POST
  @ManagedAsync
  @Produces(MediaType.APPLICATION_JSON)
  @Consumes(MediaType.APPLICATION_JSON)
  @Path("/segments")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.UPLOAD_SEGMENT, tableScopeParam = "tableName")
  @Authenticate(AccessType.CREATE)
  @ApiOperation(value = "Upload a segment", notes = "Upload a segment as json")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Successfully uploaded segment"),
      @ApiResponse(code = 400, message = "Bad Request"),
      @ApiResponse(code = 403, message = "Segment validation fails"),
      @ApiResponse(code = 409, message = "Segment already exists or another parallel push in progress"),
      @ApiResponse(code = 410, message = "Segment to refresh does not exist"),
      @ApiResponse(code = 412, message = "CRC check fails"),
      @ApiResponse(code = 413, message = ARCHIVE_LIMIT_RESPONSE),
      @ApiResponse(code = 500, message = "Internal error")
  })
  @TrackInflightRequestMetrics
  @TrackedByGauge(gauge = ControllerGauge.SEGMENT_UPLOADS_IN_PROGRESS)
  // We use this endpoint with URI upload because a request sent with the multipart content type will reject the POST
  // request if a multipart object is not sent. This endpoint does not move the segment to its final location;
  // it keeps it at the downloadURI header that is set. We will not support this endpoint going forward.
  public void uploadSegmentAsJson(String segmentJsonStr,
      @ApiParam(value = "Name of the table to upload into. Must match segment.table.name in segment metadata when both "
          + "are set. Falls back to metadata when omitted.")
      @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_NAME)
      String tableName,
      @ApiParam(value = "Type of the table") @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_TYPE)
      @DefaultValue("OFFLINE") String tableType,
      @ApiParam(value = "Whether to enable parallel push protection") @DefaultValue("false")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ENABLE_PARALLEL_PUSH_PROTECTION)
      boolean enableParallelPushProtection,
      @ApiParam(value = "Whether to refresh if the segment already exists") @DefaultValue("true")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ALLOW_REFRESH) boolean allowRefresh,
      @Context HttpHeaders headers, @Context Request request, @Suspended AsyncResponse asyncResponse) {
    try {
      asyncResponse.resume(uploadSegment(tableName, TableType.valueOf(tableType.toUpperCase()), null, false,
          enableParallelPushProtection, allowRefresh, true, headers, request));
    } catch (Throwable t) {
      asyncResponse.resume(t);
    }
  }

  @POST
  @ManagedAsync
  @Produces(MediaType.APPLICATION_JSON)
  @Consumes(MediaType.MULTIPART_FORM_DATA)
  @Path("/segments")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.UPLOAD_SEGMENT, tableScopeParam = "tableName")
  @Authenticate(AccessType.CREATE)
  @ApiOperation(value = "Upload a segment", notes = "Upload a segment as binary")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Successfully uploaded segment"),
      @ApiResponse(code = 400, message = "Bad Request"),
      @ApiResponse(code = 403, message = "Segment validation fails"),
      @ApiResponse(code = 409, message = "Segment already exists or another parallel push in progress"),
      @ApiResponse(code = 410, message = "Segment to refresh does not exist"),
      @ApiResponse(code = 412, message = "CRC check fails"),
      @ApiResponse(code = 413, message = ARCHIVE_LIMIT_RESPONSE),
      @ApiResponse(code = 500, message = "Internal error")
  })
  @TrackInflightRequestMetrics
  @TrackedByGauge(gauge = ControllerGauge.SEGMENT_UPLOADS_IN_PROGRESS)
  // For the multipart endpoint, we will always move segment to final location regardless of the segment endpoint.
  public void uploadSegmentAsMultiPart(FormDataMultiPart multiPart,
      @ApiParam(value = "Name of the table to upload into. Must match segment.table.name in segment metadata when both "
          + "are set. Falls back to metadata when omitted.")
      @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_NAME)
      String tableName,
      @ApiParam(value = "Type of the table") @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_TYPE)
      @DefaultValue("OFFLINE") String tableType,
      @ApiParam(value = "Whether to enable parallel push protection") @DefaultValue("false")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ENABLE_PARALLEL_PUSH_PROTECTION)
      boolean enableParallelPushProtection,
      @ApiParam(value = "Whether to refresh if the segment already exists") @DefaultValue("true")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ALLOW_REFRESH) boolean allowRefresh,
      @Context HttpHeaders headers, @Context Request request, @Suspended AsyncResponse asyncResponse) {
    try {
      asyncResponse.resume(uploadSegment(tableName, TableType.valueOf(tableType.toUpperCase()), multiPart, true,
          enableParallelPushProtection, allowRefresh, true, headers, request));
    } catch (Throwable t) {
      asyncResponse.resume(t);
    }
  }

  @POST
  @ManagedAsync
  @Produces(MediaType.APPLICATION_JSON)
  @Consumes(MediaType.MULTIPART_FORM_DATA)
  @Path("/segments/batchUpload")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Cluster.UPLOAD_SEGMENT)
  @Authenticate(AccessType.CREATE)
  @ApiOperation(value = "Upload a batch of segments", notes = "Upload a batch of segments with METADATA upload type")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Successfully uploaded segment"),
      @ApiResponse(code = 400, message = "Bad Request"),
      @ApiResponse(code = 403, message = "Segment validation fails"),
      @ApiResponse(code = 409, message = "Segment already exists or another parallel push in progress"),
      @ApiResponse(code = 410, message = "Segment to refresh does not exist"),
      @ApiResponse(code = 412, message = "CRC check fails"),
      @ApiResponse(code = 413, message = ARCHIVE_LIMIT_RESPONSE),
      @ApiResponse(code = 500, message = "Internal error")
  })
  @TrackInflightRequestMetrics
  @TrackedByGauge(gauge = ControllerGauge.SEGMENT_UPLOADS_IN_PROGRESS)
  // This multipart based endpoint is used to upload a list of segments in batch mode. The multipart request contains
  // a single part which is an uber tar of all the segment metadata files. Additionally, the uber tar contains a special
  // file which has the segment to segment download URI mappings.
  public void uploadSegmentsAsMultiPart(FormDataMultiPart multiPart,
      @ApiParam(value = "Name of the table", required = true)
      @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_NAME)
      String tableName,
      @ApiParam(value = "Type of the table", required = true)
      @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_TYPE)
      String tableType,
      @ApiParam(value = "Whether to enable parallel push protection")
      @DefaultValue("false")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ENABLE_PARALLEL_PUSH_PROTECTION)
      boolean enableParallelPushProtection,
      @ApiParam(value = "Whether to refresh if the segment already exists")
      @DefaultValue("true")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ALLOW_REFRESH)
      boolean allowRefresh,
      @Context HttpHeaders headers,
      @Context Request request,
      @Suspended AsyncResponse asyncResponse) {
    if (StringUtils.isEmpty(tableName)) {
      throw new ControllerApplicationException(LOGGER,
          "tableName is a required field while uploading segments in batch mode.", Response.Status.BAD_REQUEST);
    }
    if (StringUtils.isEmpty(tableType)) {
      throw new ControllerApplicationException(LOGGER,
          "tableType is a required field while uploading segments in batch mode.", Response.Status.BAD_REQUEST);
    }
    if (multiPart == null) {
      throw new ControllerApplicationException(LOGGER,
          "multiPart is a required field while uploading segments in batch mode.", Response.Status.BAD_REQUEST);
    }
    try {
      asyncResponse.resume(
          uploadSegments(tableName, TableType.valueOf(tableType.toUpperCase()), multiPart, enableParallelPushProtection,
              allowRefresh, headers, request));
    } catch (Throwable t) {
      asyncResponse.resume(t);
    }
  }

  @POST
  @ManagedAsync
  @Produces(MediaType.APPLICATION_JSON)
  @Consumes(MediaType.APPLICATION_JSON)
  @Path("/v2/segments")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.UPLOAD_SEGMENT)
  @Authenticate(AccessType.CREATE)
  @ApiOperation(value = "Upload a segment", notes = "Upload a segment as json")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Successfully uploaded segment"),
      @ApiResponse(code = 400, message = "Bad Request"),
      @ApiResponse(code = 403, message = "Segment validation fails"),
      @ApiResponse(code = 409, message = "Segment already exists or another parallel push in progress"),
      @ApiResponse(code = 410, message = "Segment to refresh does not exist"),
      @ApiResponse(code = 412, message = "CRC check fails"),
      @ApiResponse(code = 413, message = ARCHIVE_LIMIT_RESPONSE),
      @ApiResponse(code = 500, message = "Internal error")
  })
  @TrackInflightRequestMetrics
  @TrackedByGauge(gauge = ControllerGauge.SEGMENT_UPLOADS_IN_PROGRESS)
  // We use this endpoint with URI upload because a request sent with the multipart content type will reject the POST
  // request if a multipart object is not sent. This endpoint is recommended for use. It differs from the first
  // endpoint in how it moves the segment to a Pinot-determined final directory.
  public void uploadSegmentAsJsonV2(String segmentJsonStr,
      @ApiParam(value = "Name of the table to upload into. Overrides segment.table.name in segment metadata when set.")
      @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_NAME)
      String tableName,
      @ApiParam(value = "Type of the table") @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_TYPE)
      @DefaultValue("OFFLINE") String tableType,
      @ApiParam(value = "Whether to enable parallel push protection") @DefaultValue("false")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ENABLE_PARALLEL_PUSH_PROTECTION)
      boolean enableParallelPushProtection,
      @ApiParam(value = "Whether to refresh if the segment already exists") @DefaultValue("true")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ALLOW_REFRESH) boolean allowRefresh,
      @Context HttpHeaders headers, @Context Request request, @Suspended AsyncResponse asyncResponse) {
    try {
      asyncResponse.resume(
          uploadSegment(tableName, TableType.valueOf(tableType.toUpperCase()), null, true, enableParallelPushProtection,
              allowRefresh, false, headers, request));
    } catch (Throwable t) {
      asyncResponse.resume(t);
    }
  }

  @POST
  @ManagedAsync
  @Produces(MediaType.APPLICATION_JSON)
  @Consumes(MediaType.MULTIPART_FORM_DATA)
  @Path("/v2/segments")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.UPLOAD_SEGMENT)
  @Authenticate(AccessType.CREATE)
  @ApiOperation(value = "Upload a segment", notes = "Upload a segment as binary")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Successfully uploaded segment"),
      @ApiResponse(code = 400, message = "Bad Request"),
      @ApiResponse(code = 403, message = "Segment validation fails"),
      @ApiResponse(code = 409, message = "Segment already exists or another parallel push in progress"),
      @ApiResponse(code = 410, message = "Segment to refresh does not exist"),
      @ApiResponse(code = 412, message = "CRC check fails"),
      @ApiResponse(code = 413, message = ARCHIVE_LIMIT_RESPONSE),
      @ApiResponse(code = 500, message = "Internal error")
  })
  @TrackInflightRequestMetrics
  @TrackedByGauge(gauge = ControllerGauge.SEGMENT_UPLOADS_IN_PROGRESS)
  public void uploadSegmentAsMultiPartV2(FormDataMultiPart multiPart,
      @ApiParam(value = "Name of the table to upload into. Overrides segment.table.name in segment metadata when set.")
      @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_NAME)
      String tableName,
      @ApiParam(value = "Type of the table") @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_TYPE)
      @DefaultValue("OFFLINE") String tableType,
      @ApiParam(value = "Whether to enable parallel push protection") @DefaultValue("false")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ENABLE_PARALLEL_PUSH_PROTECTION)
      boolean enableParallelPushProtection,
      @ApiParam(value = "Whether to refresh if the segment already exists") @DefaultValue("true")
      @QueryParam(FileUploadDownloadClient.QueryParameters.ALLOW_REFRESH) boolean allowRefresh,
      @Context HttpHeaders headers, @Context Request request, @Suspended AsyncResponse asyncResponse) {
    try {
      asyncResponse.resume(uploadSegment(tableName, TableType.valueOf(tableType.toUpperCase()), multiPart, true,
          enableParallelPushProtection, allowRefresh, false, headers, request));
    } catch (Throwable t) {
      asyncResponse.resume(t);
    }
  }

  @POST
  @Path("segments/{tableName}/startReplaceSegments")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.REPLACE_SEGMENT)
  @Authenticate(AccessType.UPDATE)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Start to replace segments", notes = "Start to replace segments")
  @ManagedAsync
  public void startReplaceSegments(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME", required = true) @QueryParam("type") String tableTypeStr,
      @ApiParam(value = "Force cleanup") @QueryParam("forceCleanup") @DefaultValue("false") boolean forceCleanup,
      @ApiParam(value = "Fields belonging to start replace segment request", required = true)
      StartReplaceSegmentsRequest startReplaceSegmentsRequest, @Context HttpHeaders headers,
      @Suspended AsyncResponse asyncResponse) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    TableType tableType = Constants.validateTableType(tableTypeStr);
    if (tableType == null) {
      throw new ControllerApplicationException(LOGGER, "Table type should either be offline or realtime",
          Response.Status.BAD_REQUEST);
    }
    String tableNameWithType =
        ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, tableType, LOGGER).get(0);
    ResourceUtils.checkMaterializedViewWrite(tableNameWithType, headers, _pinotHelixResourceManager,
        _accessControlFactory, LOGGER);
    try {
      String segmentLineageEntryId = _pinotHelixResourceManager.startReplaceSegments(tableNameWithType,
          startReplaceSegmentsRequest.getSegmentsFrom(), startReplaceSegmentsRequest.getSegmentsTo(), forceCleanup,
          startReplaceSegmentsRequest.getCustomMap());
      asyncResponse.resume(
          Response.ok(JsonUtils.newObjectNode().put("segmentLineageEntryId", segmentLineageEntryId)).build());
    } catch (Exception e) {
      _controllerMetrics.addMeteredTableValue(tableNameWithType, ControllerMeter.NUMBER_START_REPLACE_FAILURE, 1);
      asyncResponse.resume(
          new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.INTERNAL_SERVER_ERROR, e));
    }
  }

  @POST
  @Path("segments/{tableName}/endReplaceSegments")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.REPLACE_SEGMENT)
  @Authenticate(AccessType.UPDATE)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "End to replace segments", notes = "End to replace segments")
  @ManagedAsync
  public void endReplaceSegments(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME", required = true) @QueryParam("type") String tableTypeStr,
      @ApiParam(value = "Segment lineage entry id returned by startReplaceSegments API", required = true)
      @QueryParam("segmentLineageEntryId") String segmentLineageEntryId,
      @ApiParam(value = "Trigger an immediate segment cleanup") @QueryParam("cleanup") @DefaultValue("false")
      boolean cleanupSegments,
      @ApiParam(value = "Fields belonging to end replace segment request")
      EndReplaceSegmentsRequest endReplaceSegmentsRequest, @Context HttpHeaders headers,
      @Suspended AsyncResponse asyncResponse) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    TableType tableType = Constants.validateTableType(tableTypeStr);
    if (tableType == null) {
      throw new ControllerApplicationException(LOGGER, "Table type should either be offline or realtime",
          Response.Status.BAD_REQUEST);
    }
    String tableNameWithType =
        ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, tableType, LOGGER).get(0);
    ResourceUtils.checkMaterializedViewWrite(tableNameWithType, headers, _pinotHelixResourceManager,
        _accessControlFactory, LOGGER);
    try {
      // Check that the segment lineage entry id is valid
      Preconditions.checkNotNull(segmentLineageEntryId, "'segmentLineageEntryId' should not be null");
      _pinotHelixResourceManager.endReplaceSegments(tableNameWithType, segmentLineageEntryId,
          endReplaceSegmentsRequest);
      if (cleanupSegments) {
        _pinotHelixResourceManager.invokeControllerPeriodicTask(tableNameWithType, RetentionManager.TASK_NAME, null);
      }
      asyncResponse.resume(Response.ok().build());
    } catch (Exception e) {
      _controllerMetrics.addMeteredTableValue(tableNameWithType, ControllerMeter.NUMBER_END_REPLACE_FAILURE, 1);
      asyncResponse.resume(
          new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.INTERNAL_SERVER_ERROR, e));
    }
  }

  @POST
  @Path("segments/{tableName}/revertReplaceSegments")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.REPLACE_SEGMENT)
  @Authenticate(AccessType.UPDATE)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Revert segments replacement", notes = "Revert segments replacement")
  @ManagedAsync
  public void revertReplaceSegments(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME", required = true) @QueryParam("type") String tableTypeStr,
      @ApiParam(value = "Segment lineage entry id to revert", required = true) @QueryParam("segmentLineageEntryId")
      String segmentLineageEntryId,
      @ApiParam(value = "Force revert in case the user knows that the lineage entry is interrupted")
      @QueryParam("forceRevert") @DefaultValue("false") boolean forceRevert,
      @ApiParam(value = "Fields belonging to revert replace segment request")
      RevertReplaceSegmentsRequest revertReplaceSegmentsRequest, @Context HttpHeaders headers,
      @Suspended AsyncResponse asyncResponse) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    TableType tableType = Constants.validateTableType(tableTypeStr);
    if (tableType == null) {
      throw new ControllerApplicationException(LOGGER, "Table type should either be offline or realtime",
          Response.Status.BAD_REQUEST);
    }
    String tableNameWithType =
        ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, tableType, LOGGER).get(0);
    ResourceUtils.checkMaterializedViewWrite(tableNameWithType, headers, _pinotHelixResourceManager,
        _accessControlFactory, LOGGER);
    try {
      // Check that the segment lineage entry id is valid
      Preconditions.checkNotNull(segmentLineageEntryId, "'segmentLineageEntryId' should not be null");
      _pinotHelixResourceManager.revertReplaceSegments(tableNameWithType, segmentLineageEntryId, forceRevert,
          revertReplaceSegmentsRequest);
      asyncResponse.resume(Response.ok().build());
    } catch (Exception e) {
      _controllerMetrics.addMeteredTableValue(tableNameWithType, ControllerMeter.NUMBER_REVERT_REPLACE_FAILURE, 1);
      asyncResponse.resume(
          new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.INTERNAL_SERVER_ERROR, e));
    }
  }

  @POST
  @ManagedAsync
  @Produces(MediaType.APPLICATION_JSON)
  @Consumes(MediaType.MULTIPART_FORM_DATA)
  @Path("segments/reingested")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.UPLOAD_SEGMENT)
  @Authenticate(AccessType.CREATE)
  @ApiOperation(value = "Reingest a realtime segment", notes = "Reingest a segment as multipart file")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Successfully reingested segment"),
      @ApiResponse(code = 400, message = "Bad Request"),
      @ApiResponse(code = 403, message = "Segment validation fails"),
      @ApiResponse(code = 409, message = "Segment already exists or another parallel push in progress"),
      @ApiResponse(code = 412, message = "CRC check fails"),
      @ApiResponse(code = 413, message = ARCHIVE_LIMIT_RESPONSE),
      @ApiResponse(code = 500, message = "Internal error")
  })
  @TrackInflightRequestMetrics
  @TrackedByGauge(gauge = ControllerGauge.REINGESTED_SEGMENT_UPLOADS_IN_PROGRESS)
  public void uploadReingestedSegment(FormDataMultiPart multiPart,
      @ApiParam(value = "Name of the table", required = true)
      @QueryParam(FileUploadDownloadClient.QueryParameters.TABLE_NAME) String tableName, @Context HttpHeaders headers,
      @Context Request request, @Suspended AsyncResponse asyncResponse) {
    try {
      asyncResponse.resume(uploadReingestedSegment(tableName, multiPart, headers, request));
    } catch (Throwable t) {
      asyncResponse.resume(t);
    }
  }

  private static void createSegmentFileFromMultipart(FormDataMultiPart multiPart, File destFile)
      throws IOException {
    // Read segment file or segment metadata file and directly use that information to update zk
    Map<String, List<FormDataBodyPart>> segmentMetadataMap = multiPart.getFields();
    if (!validateMultiPart(segmentMetadataMap, null)) {
      throw new ControllerApplicationException(LOGGER, "Invalid multi-part form for segment metadata",
          Response.Status.BAD_REQUEST);
    }
    FormDataBodyPart segmentMetadataBodyPart = segmentMetadataMap.values().iterator().next().get(0);
    try (InputStream inputStream = segmentMetadataBodyPart.getValueAs(InputStream.class);
        OutputStream outputStream = new FileOutputStream(destFile)) {
      IOUtils.copyLarge(inputStream, outputStream);
    } finally {
      multiPart.cleanup();
    }
  }

  @VisibleForTesting
  static void createSegmentFileFromBodyPart(FormDataBodyPart segmentMetadataBodyPart, File destFile)
      throws IOException {
    try (InputStream inputStream = segmentMetadataBodyPart.getValueAs(InputStream.class);
        OutputStream outputStream = new FileOutputStream(destFile)) {
      IOUtils.copyLarge(inputStream, outputStream);
    } finally {
      segmentMetadataBodyPart.cleanup();
    }
  }

  @VisibleForTesting
  static void createSegmentFileFromSegmentMetadataInfo(SegmentMetadataInfo metadataInfo, File destFile)
      throws IOException {
    File creationMetaFile = metadataInfo.getSegmentCreationMetaFile();
    File metadataPropertiesFile = metadataInfo.getSegmentMetadataPropertiesFile();
    String uuid = UUID.randomUUID().toString();
    File segmentMetadataDir =
        new File(FileUtils.getTempDirectory(), SegmentUploadConstants.SEGMENT_METADATA_DIR_PREFIX + uuid);
    File segmentMetadataTarFile = new File(FileUtils.getTempDirectory(),
        SegmentUploadConstants.SEGMENT_METADATA_TAR_FILE_PREFIX + uuid + TarCompressionUtils.TAR_GZ_FILE_EXTENSION);
    try {
      FileUtils.copyFile(creationMetaFile, new File(segmentMetadataDir, V1Constants.SEGMENT_CREATION_META));
      FileUtils.copyFile(metadataPropertiesFile,
          new File(segmentMetadataDir, V1Constants.MetadataKeys.METADATA_FILE_NAME));
      if (segmentMetadataTarFile.exists()) {
        FileUtils.forceDelete(segmentMetadataTarFile);
      }
      TarCompressionUtils.createCompressedTarFile(segmentMetadataDir, segmentMetadataTarFile);
      FileUtils.copyFile(segmentMetadataTarFile, destFile);
    } finally {
      // Both the staging directory and the intermediate tar file are scoped to this call. Delete quietly so that a
      // cleanup failure does not mask the exception that caused it.
      FileUtils.deleteQuietly(segmentMetadataDir);
      FileUtils.deleteQuietly(segmentMetadataTarFile);
    }
  }

  // The multipart input would contain a single multipart and this part would contain the segment metadata
// files (creation.meta, metadata.properties), and an additional mapping file names 'all_segments_metadata' which
// would contain the mappings from segment names to segment download URI's.
  @VisibleForTesting
  static Map<String, SegmentMetadataInfo> createSegmentsMetadataInfoMap(FormDataMultiPart multiPart,
      List<File> tempFiles, ControllerConf controllerConf, ArchivePathBudget pathBudget) {
    List<BodyPart> bodyParts = multiPart.getBodyParts();
    validateMultiPartForBatchSegmentUpload(bodyParts);
    FormDataBodyPart bodyPartFromReq = (FormDataBodyPart) bodyParts.get(0);

    String uuid = UUID.randomUUID().toString();
    File allSegmentsMetadataTarFile = new File(FileUtils.getTempDirectory(),
        SegmentUploadConstants.ALL_SEGMENTS_METADATA_TAR_FILE_PREFIX + uuid
            + TarCompressionUtils.TAR_GZ_FILE_EXTENSION);
    tempFiles.add(allSegmentsMetadataTarFile);
    try {
      createSegmentFileFromBodyPart(bodyPartFromReq, allSegmentsMetadataTarFile);
    } catch (IOException e) {
      throw new ControllerApplicationException(LOGGER, "Failed to extract segment metadata files from the input "
          + "request. ", Response.Status.INTERNAL_SERVER_ERROR, e);
    }

    List<File> segmentsMetadataFiles = new ArrayList<>();
    File allSegmentsMetadataDir = new File(FileUtils.getTempDirectory(),
        SegmentUploadConstants.ALL_SEGMENTS_METADATA_DIR_PREFIX + uuid);
    // This directory backs the File handles held by the returned SegmentMetadataInfo values, so it can only be
    // removed once the caller is done with the map
    tempFiles.add(allSegmentsMetadataDir);
    try {
      FileUtils.forceMkdir(allSegmentsMetadataDir);
      List<File> metadataFiles = TarCompressionUtils.untarWithLimits(allSegmentsMetadataTarFile, allSegmentsMetadataDir,
          controllerConf.getBatchSegmentMetadataMaxExpandedBytes(), controllerConf.getBatchSegmentMetadataMaxEntries(),
          pathBudget);
      if (!metadataFiles.isEmpty()) {
        segmentsMetadataFiles.addAll(metadataFiles);
      }
    } catch (ArchiveExtractionLimitException e) {
      throw archiveLimitExceeded(e);
    } catch (IOException e) {
      throw new ControllerApplicationException(LOGGER, "Failed to unzip the segment metadata files. ",
          Response.Status.INTERNAL_SERVER_ERROR, e);
    }

    Map<String, SegmentMetadataInfo> segmentsMetadataInfoMap = new HashMap<>();
    for (File file : segmentsMetadataFiles) {
      String fileName = file.getName();
      if (fileName.equalsIgnoreCase(SegmentUploadConstants.ALL_SEGMENTS_METADATA_FILENAME)) {
        try (InputStream inputStream = FileUtils.openInputStream(file)) {
          final InputStreamReader reader = new InputStreamReader(inputStream, Charsets.toCharset(
              StandardCharsets.UTF_8));
          try (BufferedReader bufReader = IOUtils.toBufferedReader(reader)) {
            String segmentNameLine;
            String segmentDownloadURILine;
            // Within the ALL_SEGMENTS_METADATA_FILENAME file, odd lines represent segment names and even lines
            // represent the segment download uri.
            while ((segmentNameLine = bufReader.readLine()) != null) {
              segmentDownloadURILine = bufReader.readLine();
              if (StringUtils.isEmpty(segmentDownloadURILine)) {
                throw new ControllerApplicationException(LOGGER, String.format("Failed to find the segment download uri"
                        + " within the file: %s for segment: %s", SegmentUploadConstants.ALL_SEGMENTS_METADATA_FILENAME,
                    segmentNameLine), Response.Status.INTERNAL_SERVER_ERROR);
              }
              SegmentMetadataInfo segmentMetadataInfo = segmentsMetadataInfoMap.getOrDefault(segmentNameLine,
                  new SegmentMetadataInfo());
              segmentMetadataInfo.setSegmentDownloadURI(segmentDownloadURILine);
              segmentsMetadataInfoMap.put(segmentNameLine, segmentMetadataInfo);
            }
          }
        } catch (IOException e) {
          throw new ControllerApplicationException(LOGGER, String.format("Failed to read the file: %s",
              SegmentUploadConstants.ALL_SEGMENTS_METADATA_FILENAME), Response.Status.INTERNAL_SERVER_ERROR, e);
        }
      } else if (fileName.endsWith("." + V1Constants.SEGMENT_CREATION_META)) {
        int suffixLength = V1Constants.SEGMENT_CREATION_META.length() + 1;
        String segmentName = fileName.substring(0, fileName.length() - suffixLength);
        SegmentMetadataInfo segmentMetadataInfo = segmentsMetadataInfoMap.getOrDefault(segmentName,
            new SegmentMetadataInfo());
        segmentMetadataInfo.setSegmentCreationMetaFile(file);
        segmentsMetadataInfoMap.put(segmentName, segmentMetadataInfo);
      } else if (fileName.endsWith("." + V1Constants.MetadataKeys.METADATA_FILE_NAME)) {
        int suffixLength = V1Constants.MetadataKeys.METADATA_FILE_NAME.length() + 1;
        String segmentName = fileName.substring(0, fileName.length() - suffixLength);
        SegmentMetadataInfo segmentMetadataInfo = segmentsMetadataInfoMap.getOrDefault(segmentName,
            new SegmentMetadataInfo());
        segmentMetadataInfo.setSegmentMetadataPropertiesFile(file);
        segmentsMetadataInfoMap.put(segmentName, segmentMetadataInfo);
      }
    }
    return segmentsMetadataInfoMap;
  }

  private FileUploadType getUploadType(String uploadTypeStr) {
    if (uploadTypeStr != null) {
      return FileUploadType.valueOf(uploadTypeStr);
    } else {
      return FileUploadType.getDefaultUploadType();
    }
  }

  @VisibleForTesting
  static void validateMultiPartForBatchSegmentUpload(List<BodyPart> bodyParts) {
    if (bodyParts.isEmpty()) {
      throw new ControllerApplicationException(LOGGER, "Multipart request contains zero parts.",
          Response.Status.BAD_REQUEST);
    }

    if (bodyParts.size() > 1) {
      throw new ControllerApplicationException(LOGGER, "Multipart request contains more than one part in batch mode.",
          Response.Status.BAD_REQUEST);
    }
  }

  // Validate that there is one file that is in the input.
  public static boolean validateMultiPart(Map<String, List<FormDataBodyPart>> map, String segmentName) {
    boolean isGood = true;
    if (map.size() != 1) {
      LOGGER.warn("Incorrect number of multi-part elements: {} (segmentName {}). Picking one", map.size(), segmentName);
      isGood = false;
    }
    List<FormDataBodyPart> bodyParts = map.values().iterator().next();
    if (bodyParts.size() != 1) {
      LOGGER.warn("Incorrect number of elements in list in first part: {} (segmentName {}). Picking first one",
          bodyParts.size(), segmentName);
      isGood = false;
    }
    return isGood;
  }
}
