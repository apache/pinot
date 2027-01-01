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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.io.ByteStreams;
import io.swagger.annotations.Api;
import io.swagger.annotations.ApiKeyAuthDefinition;
import io.swagger.annotations.ApiOperation;
import io.swagger.annotations.ApiParam;
import io.swagger.annotations.ApiResponse;
import io.swagger.annotations.ApiResponses;
import io.swagger.annotations.Authorization;
import io.swagger.annotations.SecurityDefinition;
import io.swagger.annotations.SwaggerDefinition;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.ws.rs.Consumes;
import javax.ws.rs.DELETE;
import javax.ws.rs.DefaultValue;
import javax.ws.rs.Encoded;
import javax.ws.rs.GET;
import javax.ws.rs.HeaderParam;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.helix.model.IdealState;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.datamodel.serializer.ZNRecordSerializer;
import org.apache.helix.zookeeper.zkclient.exception.ZkMarshallingError;
import org.apache.pinot.common.exception.InvalidConfigException;
import org.apache.pinot.common.lineage.SegmentLineage;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.metadata.segment.SegmentPartitionMetadata;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadataCustomMapModifier;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.PauselessConsumptionUtils;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.common.utils.UploadedRealtimeSegmentName;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.access.Authenticate;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.PinotResourceManagerResponse;
import org.apache.pinot.controller.util.TableMetadataReader;
import org.apache.pinot.controller.util.TableTierReader;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.Authorize;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.segment.spi.partition.metadata.ColumnPartitionMetadata;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.spi.utils.CommonConstants.DATABASE;
import static org.apache.pinot.spi.utils.CommonConstants.SWAGGER_AUTHORIZATION_KEY;


/// Segment admin rest APIs:
///
/// - GET requests:
///   - "/segments/{tableName}": get the name of all segments
///   - "/segments/{tableName}/servers": get a map from server to segments hosted by the server
///   - "/segments/{tableName}/crc": get a map from segment to CRC of the segment (OFFLINE table only)
///   - "/segments/{tableName}/{segmentName}/metadata: get the metadata for a segment
///   - "/segments/{tableName}/metadata: get the metadata for all segments from the server
///   - "/segments/{tableName}/zkmetadata: get the zk metadata for all segments of a table
///   - "/segments/{tableName}/{segmentName}/tiers": get storage tier for the segment in the table
///   - "/segments/{tableName}/tiers": get storage tier for all segments in the table
/// - POST requests:
///   - "/segments/{tableNameWithType}/{segmentName}/reset": reset a segment
///   - "/segments/{tableNameWithType}/reset": reset all segments
///   - "/segments/{tableName}/delete": delete the segments in the payload
/// - PUT requests:
///   - "/segments/{tableNameWithType}/{segmentName}/metadata": update the custom map in segment ZK metadata
/// - DELETE requests:
///   - "/segments/{tableName}/{segmentName}": delete a segment
///   - "/segments/{tableName}: delete all segments
/// - The following requests can take a query parameter "type" (OFFLINE or REALTIME) for table type. The request will
///   be performed to tables that match the table name and type.
///   E.g. "foobar_OFFLINE" matches:
///   ("foobar_OFFLINE", null), ("foobar_OFFLINE", OFFLINE), ("foobar", null), ("foobar", OFFLINE);
///   "foobar_OFFLINE" does not match:
///   ("foo", null), ("foobar_REALTIME", null), ("foobar_REALTIME", OFFLINE), ("foobar_OFFLINE", REALTIME).
///   - Requests with optional "type":
///     - "GET /segments/{tableName}"
///     - "GET /segments/{tableName}/servers"
///   - Requests with mandatory "type":
///     - "DELETE /segments/{tableName}"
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
public class PinotSegmentRestletResource {
  private static final Logger LOGGER = LoggerFactory.getLogger(PinotSegmentRestletResource.class);
  // Bound memory used to read untrusted JSON independently of the resulting ZNRecord size. This endpoint accepts
  // small custom-map control messages, not segment data; the limit is part of its API contract.
  private static final int MAX_CUSTOM_MAP_MODIFIER_SIZE_BYTES = 64 * 1024;

  @Inject
  ControllerConf _controllerConf;

  @Inject
  PinotHelixResourceManager _pinotHelixResourceManager;

  @Inject
  Executor _executor;

  @Inject
  AccessControlFactory _accessControlFactory;

  @Inject
  HttpClientConnectionManager _connectionManager;

  @GET
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/segments/{tableName}")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Cluster.GET_SEGMENT)
  @ApiOperation(value = "List all segments. An optional 'excludeReplacedSegments' parameter is used to get the"
      + " list of segments which has not yet been replaced (determined by segment lineage entries) and can be queried"
      + " from the table. The value is false by default.",
      // TODO: more and more filters can be added later on, like excludeErrorSegments, excludeConsumingSegments, etc.
      notes = "List all segments")
  public List<Map<TableType, List<String>>> getSegments(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME") @QueryParam("type") String tableTypeStr,
      @ApiParam(value = "Whether to exclude replaced segments in the response, which have been replaced"
          + " specified in the segment lineage entries and cannot be queried from the table")
      @QueryParam("excludeReplacedSegments") String excludeReplacedSegments,
      @ApiParam(value = "Start timestamp (inclusive)") @QueryParam("startTimestamp") @DefaultValue("")
      String startTimestampStr,
      @ApiParam(value = "End timestamp (exclusive)") @QueryParam("endTimestamp") @DefaultValue("")
      String endTimestampStr,
      @ApiParam(value = "Whether to exclude the segments overlapping with the timestamps, false by default")
      @QueryParam("excludeOverlapping") @DefaultValue("false") boolean excludeOverlapping,
      @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    boolean shouldExcludeReplacedSegments = Boolean.parseBoolean(excludeReplacedSegments);
    return selectSegments(tableName, tableTypeStr, shouldExcludeReplacedSegments,
        startTimestampStr, endTimestampStr, excludeOverlapping)
        .stream()
        .map(pair -> Map.of(pair.getKey(), pair.getValue()))
        .collect(Collectors.toList());
  }

  @GET
  @Path("segments/{tableName}/servers")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_SERVER_MAP)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Get a map from server to segments hosted by the server",
      notes = "Get a map from server to segments hosted by the server")
  public List<Map<String, Object>> getServerToSegmentsMap(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME") @QueryParam("type") String tableTypeStr,
      @QueryParam("verbose") @DefaultValue("true") boolean verbose, @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    List<String> tableNamesWithType = ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName,
        Constants.validateTableType(tableTypeStr), LOGGER);
    List<Map<String, Object>> resultList = new ArrayList<>(tableNamesWithType.size());
    for (String tableNameWithType : tableNamesWithType) {
      Map<String, Object> resultForTable = new LinkedHashMap<>();
      resultForTable.put("tableName", tableNameWithType);
      if (!verbose) {
        resultForTable.put("serverToSegmentsCountMap",
            _pinotHelixResourceManager.getServerToSegmentsCountMap(tableNameWithType));
      } else {
        Map<String, List<String>> serverToSegmentsMap =
            _pinotHelixResourceManager.getServerToSegmentsMap(tableNameWithType);
        resultForTable.put("serverToSegmentsMap", serverToSegmentsMap);
        resultForTable.put("serverToSegmentsCountMap", getServerToSegmentCountMap(serverToSegmentsMap));
      }
      resultList.add(resultForTable);
    }
    return resultList;
  }

  private Map<String, Integer> getServerToSegmentCountMap(Map<String, List<String>> serverToSegmentsMap) {
    Map<String, Integer> serverToSegmentCount = new TreeMap<>();
    for (Map.Entry<String, List<String>> entry : serverToSegmentsMap.entrySet()) {
      serverToSegmentCount.put(entry.getKey(), entry.getValue().size());
    }
    return serverToSegmentCount;
  }

  @GET
  @Path("segments/{tableName}/lineage")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_SEGMENT_LINEAGE)
  @Authenticate(AccessType.READ)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "List segment lineage", notes = "List segment lineage in chronologically sorted order")
  public Response listSegmentLineage(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME", required = true) @QueryParam("type") String tableTypeStr,
      @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    TableType tableType = Constants.validateTableType(tableTypeStr);
    if (tableType == null) {
      throw new ControllerApplicationException(LOGGER, "Table type should either be offline or realtime",
          Status.BAD_REQUEST);
    }
    String tableNameWithType =
        ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, tableType, LOGGER).get(0);
    try {
      Response.ResponseBuilder builder = Response.ok();
      SegmentLineage segmentLineage = _pinotHelixResourceManager.listSegmentLineage(tableNameWithType);
      if (segmentLineage != null) {
        builder.entity(segmentLineage.toJsonObject());
      }
      return builder.build();
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Exception while listing segment lineage: %s for table: %s.", e.getMessage(),
              tableNameWithType), Status.INTERNAL_SERVER_ERROR, e);
    }
  }

  @GET
  @Path("segments/{tableName}/crc")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_SEGMENT_MAP)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Get a map from segment to CRC of the segment (only apply to OFFLINE table)",
      notes = "Get a map from segment to CRC of the segment (only apply to OFFLINE table)")
  public Map<String, String> getSegmentToCrcMap(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    String offlineTableName =
        ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, TableType.OFFLINE, LOGGER)
            .get(0);
    return _pinotHelixResourceManager.getSegmentsCrcForTable(offlineTableName);
  }

  @GET
  @Path("segments/{tableName}/{segmentName}/metadata")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_METADATA)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Get the metadata for a segment", notes = "Get the metadata for a segment")
  public Map<String, Object> getSegmentMetadata(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "Name of the segment", required = true) @PathParam("segmentName") @Encoded String segmentName,
      @ApiParam(value = "Columns name", allowMultiple = true) @QueryParam("columns") List<String> columns,
      @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    segmentName = URIUtils.decode(segmentName);
    Map<String, String> segmentMetadata = null;
    if (TableNameBuilder.getTableTypeFromTableName(tableName) != null) {
      segmentMetadata = getSegmentMetadataInternal(tableName, segmentName);
    } else {
      segmentMetadata = getSegmentMetadataInternal(TableNameBuilder.OFFLINE.tableNameWithType(tableName), segmentName);
      if (segmentMetadata == null) {
        segmentMetadata =
            getSegmentMetadataInternal(TableNameBuilder.REALTIME.tableNameWithType(tableName), segmentName);
      }
    }

    if (segmentMetadata != null) {
      Map<String, Object> result = new HashMap<>(segmentMetadata);
      if (!columns.isEmpty()) {
        JsonNode segmentsMetadataJson = getExtraMetaData(tableName, segmentName, columns);
        if (segmentsMetadataJson.has("indexes")) {
          result.put("indexes", segmentsMetadataJson.get("indexes"));
        }
        if (segmentsMetadataJson.has("columns")) {
          result.put("columns", segmentsMetadataJson.get("columns"));
        }
      }
      return result;
    } else {
      throw new ControllerApplicationException(LOGGER,
          "Failed to find segment: " + segmentName + " in table: " + tableName, Status.NOT_FOUND);
    }
  }

  @PUT
  @Path("segments/{tableNameWithType}/{segmentName}/metadata")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableNameWithType", action = Actions.Table.UPLOAD_SEGMENT)
  @Authenticate(AccessType.UPDATE)
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Update the custom map in the ZK metadata for a segment",
      notes = "Updates only the segment ZK metadata custom map without uploading or refreshing the segment. "
          + "The modifier JSON request body is limited to 64 KiB.")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Success"),
      @ApiResponse(code = 400, message = "Invalid table name, CRC, or custom map modifier"),
      @ApiResponse(code = 404, message = "Table or segment not found"),
      @ApiResponse(code = 409, message = "Segment metadata changed concurrently"),
      @ApiResponse(code = 412, message = "Segment CRC does not match"),
      @ApiResponse(code = 413, message = "Modifier exceeds 64 KiB or resulting ZK metadata exceeds the Helix "
          + "serializer write limit")
  })
  public SuccessResponse updateSegmentZKMetadataCustomMap(
      @ApiParam(value = "Table name with type", required = true, example = "myTable_OFFLINE")
      @PathParam("tableNameWithType") String tableNameWithType,
      @ApiParam(value = "Name of the segment", required = true) @PathParam("segmentName") @Encoded String segmentName,
      @ApiParam(value = "Expected segment CRC", required = true) @HeaderParam(HttpHeaders.IF_MATCH)
      String expectedCrcString,
      @ApiParam(value = "Custom map modifier", required = true) InputStream customMapModifierInputStream,
      @Context HttpHeaders headers) {
    tableNameWithType = DatabaseUtils.translateTableName(tableNameWithType, headers);
    segmentName = decodePathSegment(segmentName);
    // The metadata path is built from these names in ZKMetadataProvider. A slash can address a different znode;
    // an empty segment name cannot name a znode. Other legal segment-name characters are left unchanged.
    if (tableNameWithType.contains("/") || segmentName.isEmpty() || segmentName.contains("/")) {
      throw new ControllerApplicationException(LOGGER, "Invalid table or segment path", Status.BAD_REQUEST);
    }
    if (TableNameBuilder.getTableTypeFromTableName(tableNameWithType) == null) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Table type not provided with table name: %s", tableNameWithType), Status.BAD_REQUEST);
    }
    String customMapModifierJson = readCustomMapModifier(customMapModifierInputStream);

    long expectedCrc;
    try {
      expectedCrc = Long.parseLong(expectedCrcString);
    } catch (NumberFormatException e) {
      throw new ControllerApplicationException(LOGGER, "Missing or invalid If-Match segment CRC", Status.BAD_REQUEST,
          e);
    }

    SegmentZKMetadataCustomMapModifier customMapModifier;
    try {
      customMapModifier = new SegmentZKMetadataCustomMapModifier(customMapModifierJson);
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, "Invalid segment ZK metadata custom map modifier",
          Status.BAD_REQUEST, e);
    }

    ZNRecord segmentMetadataRecord =
        _pinotHelixResourceManager.getSegmentMetadataZnRecord(tableNameWithType, segmentName);
    if (segmentMetadataRecord == null) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Failed to find segment: %s in table: %s", segmentName, tableNameWithType), Status.NOT_FOUND);
    }
    SegmentZKMetadata segmentZKMetadata = new SegmentZKMetadata(segmentMetadataRecord);
    if (segmentZKMetadata.getSegmentUploadStartTime() > 0) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Segment upload is in progress for segment: %s in table: %s", segmentName,
              tableNameWithType), Status.CONFLICT);
    }
    if (segmentZKMetadata.getCrc() != expectedCrc) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Segment CRC does not match for segment: %s in table: %s", segmentName, tableNameWithType),
          Status.PRECONDITION_FAILED);
    }
    segmentZKMetadata.setCustomMap(customMapModifier.modifyMap(segmentZKMetadata.getCustomMap()));
    boolean updated;
    try {
      updated = _pinotHelixResourceManager.updateZkMetadataWithoutDataChange(tableNameWithType, segmentZKMetadata,
          segmentMetadataRecord.getVersion());
      if (!updated) {
        // Helix's accessor returns false for both a version conflict and a serialization failure. Reproduce the
        // serializer's compression-aware size check only on failure, keeping successful writes single-pass.
        new ZNRecordSerializer().serialize(segmentZKMetadata.toZNRecord());
      }
    } catch (ZkMarshallingError e) {
      // Helix wraps encoding failures with a cause; exceeding the record limit has no underlying exception.
      if (e.getCause() != null) {
        throw e;
      }
      throw new ControllerApplicationException(LOGGER, "Resulting segment ZK metadata is too large",
          Status.REQUEST_ENTITY_TOO_LARGE, e);
    }
    if (!updated) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Segment metadata changed concurrently for segment: %s in table: %s", segmentName,
              tableNameWithType), Status.CONFLICT);
    }
    return new SuccessResponse(
        String.format("Successfully updated ZK metadata for segment: %s in table: %s", segmentName,
            tableNameWithType));
  }

  private static String readCustomMapModifier(@Nullable InputStream inputStream) {
    if (inputStream == null) {
      throw new ControllerApplicationException(LOGGER, "Missing segment ZK metadata custom map modifier",
          Status.BAD_REQUEST);
    }
    try {
      byte[] bytes = ByteStreams.toByteArray(ByteStreams.limit(inputStream, MAX_CUSTOM_MAP_MODIFIER_SIZE_BYTES + 1L));
      if (bytes.length > MAX_CUSTOM_MAP_MODIFIER_SIZE_BYTES) {
        throw new ControllerApplicationException(LOGGER, "Segment ZK metadata custom map modifier is too large",
            Status.REQUEST_ENTITY_TOO_LARGE);
      }
      return new String(bytes, StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new ControllerApplicationException(LOGGER, "Failed to read segment ZK metadata custom map modifier",
          Status.BAD_REQUEST, e);
    }
  }

  private static String decodePathSegment(String pathSegment) {
    // URIUtils uses form decoding, where '+' represents a space. Here the value is a path component, so a literal
    // plus must survive whether supplied raw or as %2B by the client; percent escapes still decode once.
    return URIUtils.decode(pathSegment.replace("+", "%2B"));
  }

  private JsonNode getExtraMetaData(String tableName, String segmentName, List<String> columns) {
    try {
      TableMetadataReader tableMetadataReader =
          new TableMetadataReader(_executor, _connectionManager, _pinotHelixResourceManager);
      return tableMetadataReader.getSegmentMetadata(tableName, segmentName, columns,
          _controllerConf.getServerAdminRequestTimeoutSeconds() * 1000);
    } catch (InvalidConfigException e) {
      throw new ControllerApplicationException(LOGGER, e.getMessage(), Status.BAD_REQUEST);
    } catch (IOException ioe) {
      throw new ControllerApplicationException(LOGGER, "Error parsing Pinot server response: " + ioe.getMessage(),
          Status.INTERNAL_SERVER_ERROR, ioe);
    }
  }

  @Nullable
  private Map<String, String> getSegmentMetadataInternal(String tableNameWithType, String segmentName) {
    ZkHelixPropertyStore<ZNRecord> propertyStore = _pinotHelixResourceManager.getPropertyStore();
    SegmentZKMetadata segmentZKMetadata =
        ZKMetadataProvider.getSegmentZKMetadata(propertyStore, tableNameWithType, segmentName);
    return segmentZKMetadata != null ? segmentZKMetadata.toMap() : null;
  }

  /// Helper method to find the existing table based on the given table name (with or without type suffix) and segment
  /// name.
  private String getExistingTable(String tableName, String segmentName) {
    TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableName);
    if (tableType == null) {
      // Derive table type from segment name if the given table name doesn't have type suffix
      tableType = LLCSegmentName.isLLCSegment(segmentName) ? TableType.REALTIME
          : (UploadedRealtimeSegmentName.isUploadedRealtimeSegmentName(segmentName) ? TableType.REALTIME
              : TableType.OFFLINE);
    }
    return ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, tableType, LOGGER).get(0);
  }

  /// Resets the segment of the table, by disabling and then enabling it.
  /// This API will take segments to OFFLINE state, wait for External View to stabilize, and then back to
  /// ONLINE/CONSUMING state,
  /// thus effective in resetting segments or consumers in error states.
  @POST
  @Path("segments/{tableNameWithType}/{segmentName}/reset")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.RESET_SEGMENT,
      tableScopeParam = "tableNameWithType")
  @Authenticate(AccessType.UPDATE)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(
      value = "Resets a segment by first disabling it, waiting for external view to stabilize, and finally enabling "
          + "it again", notes = "Resets a segment by disabling and then enabling it")
  public SuccessResponse resetSegment(
      @ApiParam(value = "Name of the table with type", required = true) @PathParam("tableNameWithType")
      String tableNameWithType,
      @ApiParam(value = "Name of the segment", required = true) @PathParam("segmentName") @Encoded String segmentName,
      @ApiParam(value = "Name of the target instance to reset") @QueryParam("targetInstance") @Nullable
      String targetInstance, @Context HttpHeaders headers) {
    tableNameWithType = DatabaseUtils.translateTableName(tableNameWithType, headers);
    segmentName = URIUtils.decode(segmentName);
    TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableNameWithType);
    try {
      Preconditions.checkState(tableType != null, "Must provide table name with type: %s", tableNameWithType);
      _pinotHelixResourceManager.resetSegment(tableNameWithType, segmentName, targetInstance);
      return new SuccessResponse(
          String.format("Successfully reset segment: %s of table: %s", segmentName, tableNameWithType));
    } catch (IllegalStateException e) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Failed to reset segments in table: %s. %s", tableNameWithType, e.getMessage()),
          Status.NOT_FOUND);
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Failed to reset segment: %s of table: %s. %s", segmentName, tableNameWithType, e.getMessage()),
          Status.INTERNAL_SERVER_ERROR);
    }
  }

  /// Resets all segments or segments with Error state of the given table
  /// This API will take segments to OFFLINE state, wait for External View to stabilize, and then back to
  /// ONLINE/CONSUMING state,
  /// thus effective in resetting segments or consumers in error states.
  @POST
  @Path("segments/{tableNameWithType}/reset")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.RESET_SEGMENT,
      tableScopeParam = "tableNameWithType")
  @Produces(MediaType.APPLICATION_JSON)
  @Authenticate(AccessType.UPDATE)
  @ApiOperation(
      value = "Resets all segments (when errorSegmentsOnly = false) or segments with Error state (when "
          + "errorSegmentsOnly = true) of the table, by first disabling them, waiting for external view to stabilize,"
          + " and finally enabling them", notes = "Resets segments by disabling and then enabling them")
  public SuccessResponse resetSegments(
      @ApiParam(value = "Name of the table with type", required = true) @PathParam("tableNameWithType")
      String tableNameWithType,
      @ApiParam(value = "Name of the target instance to reset") @QueryParam("targetInstance") @Nullable
      String targetInstance,
      @ApiParam(value = "Whether to reset only segments with error state") @QueryParam("errorSegmentsOnly")
      @DefaultValue("false") boolean errorSegmentsOnly, @Context HttpHeaders headers) {
    tableNameWithType = DatabaseUtils.translateTableName(tableNameWithType, headers);
    TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableNameWithType);
    try {
      Preconditions.checkState(tableType != null, "Must provide table name with type: %s", tableNameWithType);
      _pinotHelixResourceManager.resetSegments(tableNameWithType, targetInstance, errorSegmentsOnly);
      return new SuccessResponse(String.format("Successfully reset segments of table: %s", tableNameWithType));
    } catch (IllegalStateException e) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Failed to reset segments in table: %s. %s", tableNameWithType, e.getMessage()),
          Status.NOT_FOUND);
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Failed to reset segments in table: %s. %s", tableNameWithType, e.getMessage()),
          Status.INTERNAL_SERVER_ERROR);
    }
  }

  @POST
  @Path("segments/{tableNameWithType}/uploadFromServerToDeepstore")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableNameWithType", action = Actions.Table.UPLOAD_SEGMENT)
  @Authenticate(AccessType.UPDATE)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Upload realtime segments from server to deep store",
      notes = "Uploads realtime segments from servers (with online replicas) to deep store. "
          + "When forceMode=false (default), only uploads segments missing from deep store. "
          + "When forceMode=true, reuploads segments even if they already exist in deep store.")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Success"),
      @ApiResponse(code = 400, message = "Bad request - table must be a realtime table"),
      @ApiResponse(code = 403, message = "Managed materialized view write permission required"),
      @ApiResponse(code = 404, message = "Table not found"),
      @ApiResponse(code = 500, message = "Internal server error")
  })
  public SuccessResponse uploadFromServerToDeepstore(
      @ApiParam(value = "Name of the realtime table with type", required = true, example = "myTable_REALTIME")
      @PathParam("tableNameWithType") String tableNameWithType,
      @ApiParam(value = "List of segment names to upload. If not provided, uploads all segments.",
          allowMultiple = true) @QueryParam("segmentNames") @Nullable List<String> segmentNames,
      @ApiParam(value = "Force mode: when true, reuploads segments even if they exist in deep store",
          defaultValue = "false") @QueryParam("forceMode") @DefaultValue("false") boolean forceMode,
      @Context HttpHeaders headers) {
    tableNameWithType = DatabaseUtils.translateTableName(tableNameWithType, headers);

    // Validate this is a realtime table
    TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableNameWithType);
    if (tableType != TableType.REALTIME) {
      throw new ControllerApplicationException(LOGGER,
          "Upload from server to deep store is only supported for REALTIME tables. Provided: " + tableNameWithType,
          Status.BAD_REQUEST);
    }

    // Get table config
    TableConfig tableConfig = _pinotHelixResourceManager.getTableConfig(tableNameWithType);
    if (tableConfig == null) {
      throw new ControllerApplicationException(LOGGER,
          "Table config not found for table: " + tableNameWithType, Status.NOT_FOUND);
    }
    ResourceUtils.checkMaterializedViewWrite(tableNameWithType, tableConfig, headers, _pinotHelixResourceManager,
        _accessControlFactory, LOGGER);

    // Get segments to upload
    List<SegmentZKMetadata> segmentsToUpload;
    if (segmentNames == null || segmentNames.isEmpty()) {
      LOGGER.info("Empty/null segment list provided for table: {}. Not uploading anything.", tableNameWithType);
      return new SuccessResponse("No segments to upload for table: "
          + tableNameWithType);
    } else {
      // Upload specific segments
      segmentsToUpload = new ArrayList<>();
      for (String segmentName : segmentNames) {
        SegmentZKMetadata segmentZKMetadata =
            _pinotHelixResourceManager.getSegmentZKMetadata(tableNameWithType, segmentName);
        if (segmentZKMetadata == null) {
          LOGGER.warn("Segment not found: {} in table: {} while reuploading to deepstore",
              segmentName, tableNameWithType);
          continue;
        }
        segmentsToUpload.add(segmentZKMetadata);
      }
    }

    if (segmentsToUpload.isEmpty()) {
      return new SuccessResponse("No segments found to upload for table: " + tableNameWithType);
    }

    LOGGER.info("Uploading {} segments from server to deep store for table: {} (forceMode: {})",
        segmentsToUpload.size(), tableNameWithType, forceMode);

    // Trigger upload (with or without force mode)
    try {
      _pinotHelixResourceManager.getRealtimeSegmentManager()
          .uploadToDeepStoreIfMissing(tableConfig, segmentsToUpload, forceMode);
      String mode = forceMode ? "force upload" : "upload";
      return new SuccessResponse(
          String.format("Successfully queued %d segment(s) for %s to deep store for table: %s",
              segmentsToUpload.size(), mode, tableNameWithType));
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Failed to upload segments to deep store for table: %s. Error: %s",
              tableNameWithType, e.getMessage()), Status.INTERNAL_SERVER_ERROR, e);
    }
  }

  @DELETE
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/segments/{tableName}/{segmentName}")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.DELETE_SEGMENT)
  @Authenticate(AccessType.DELETE)
  @ApiOperation(value = "Delete a segment", notes = "Delete a segment")
  public SuccessResponse deleteSegment(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "Name of the segment", required = true) @PathParam("segmentName") @Encoded String segmentName,
      @ApiParam(value = "Retention period for the table segments (e.g. 12h, 3d); If not set, the retention period "
          + "will default to the first config that's not null: the table config, then to cluster setting, then '7d'. "
          + "Using 0d or -1d will instantly delete segments without retention")
      @QueryParam("retention") String retentionPeriod, @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    segmentName = URIUtils.decode(segmentName);
    String tableNameWithType = getExistingTable(tableName, segmentName);
    deleteSegmentsInternal(tableNameWithType, List.of(segmentName), retentionPeriod, headers);
    return new SuccessResponse("Segment deleted");
  }

  @DELETE
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/segments/{tableName}")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.DELETE_SEGMENT)
  @Authenticate(AccessType.DELETE)
  @ApiOperation(value = "Delete the list of segments provided in the queryParam else all segments",
      notes = "Delete the list of segments provided in the queryParam else all segments")
  public SuccessResponse deleteMultipleSegments(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME", required = true) @QueryParam("type") String tableTypeStr,
      @ApiParam(value = "Retention period for the table segments (e.g. 12h, 3d); If not set, the retention period "
          + "will default to the first config that's not null: the table config, then to cluster setting, then '7d'. "
          + "Using 0d or -1d will instantly delete segments without retention")
      @QueryParam("retention") String retentionPeriod,
      @ApiParam(value = "Segment names to be deleted if not provided deletes all segments by default",
          allowMultiple = true) @QueryParam("segments") List<String> segments, @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    TableType tableType = Constants.validateTableType(tableTypeStr);
    if (tableType == null) {
      throw new ControllerApplicationException(LOGGER, "Table type must not be null", Status.BAD_REQUEST);
    }
    String tableNameWithType =
        ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, tableType, LOGGER).get(0);
    if (segments.isEmpty()) {
      deleteSegmentsInternal(tableNameWithType,
          _pinotHelixResourceManager.getSegmentsFromPropertyStore(tableNameWithType), retentionPeriod, headers);
      return new SuccessResponse("All segments of table " + tableNameWithType + " deleted");
    } else {
      int numSegments = segments.size();
      deleteSegmentsInternal(tableNameWithType, segments, retentionPeriod, headers);
      if (numSegments <= 5) {
        return new SuccessResponse("Deleted segments: " + segments + " from table: " + tableNameWithType);
      } else {
        return new SuccessResponse("Deleted " + numSegments + " segments from table: " + tableNameWithType);
      }
    }
  }

  @Deprecated
  @POST
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/segments/{tableName}/delete")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.DELETE_SEGMENT)
  @Authenticate(AccessType.DELETE)
  @ApiOperation(value = "Delete the segments in the JSON array payload",
      notes = "Delete the segments in the JSON array payload")
  public SuccessResponse deleteSegments(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "Retention period for the table segments (e.g. 12h, 3d); If not set, the retention period "
          + "will default to the first config that's not null: the table config, then to cluster setting, then '7d'. "
          + "Using 0d or -1d will instantly delete segments without retention")
      @QueryParam("retention") String retentionPeriod, List<String> segments, @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    int numSegments = segments.size();
    if (numSegments == 0) {
      throw new ControllerApplicationException(LOGGER, "Segments must be provided", Status.BAD_REQUEST);
    }
    String tableNameWithType = getExistingTable(tableName, segments.get(0));
    deleteSegmentsInternal(tableNameWithType, segments, retentionPeriod, headers);
    if (numSegments <= 5) {
      return new SuccessResponse("Deleted segments: " + segments + " from table: " + tableNameWithType);
    } else {
      return new SuccessResponse("Deleted " + numSegments + " segments from table: " + tableNameWithType);
    }
  }

  @DELETE
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/segments/{tableName}/choose")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.DELETE_SEGMENT)
  @Authenticate(AccessType.DELETE)
  @ApiOperation(value = "Delete selected segments. An optional 'excludeReplacedSegments' parameter is used to get the"
      + " list of segments which has not yet been replaced (determined by segment lineage entries) and can be queried"
      + " from the table. The value is false by default.",
      // TODO: more and more filters can be added later on, like excludeErrorSegments, excludeConsumingSegments, etc.
      notes = "List all segments")
  public SuccessResponse deleteSegmentsWithTimeWindow(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME") @QueryParam("type") String tableTypeStr,
      @ApiParam(value = "Whether to ignore replaced segments for deletion, which have been replaced"
          + " specified in the segment lineage entries and cannot be queried from the table, false by default")
      @QueryParam("excludeReplacedSegments") @DefaultValue("false") boolean excludeReplacedSegments,
      @ApiParam(value = "Start timestamp (inclusive) in milliseconds", required = true) @QueryParam("startTimestamp")
      String startTimestampStr,
      @ApiParam(value = "End timestamp (exclusive) in milliseconds", required = true) @QueryParam("endTimestamp")
      String endTimestampStr,
      @ApiParam(value = "Whether to ignore segments that are partially overlapping with the [start, end)"
          + "for deletion, true by default")
      @QueryParam("excludeOverlapping") @DefaultValue("true") boolean excludeOverlapping,
      @ApiParam(value = "Retention period for the table segments (e.g. 12h, 3d); If not set, the retention period "
          + "will default to the first config that's not null: the table config, then to cluster setting, then '7d'. "
          + "Using 0d or -1d will instantly delete segments without retention")
      @QueryParam("retention") String retentionPeriod, @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    if (Strings.isNullOrEmpty(startTimestampStr) || Strings.isNullOrEmpty(endTimestampStr)) {
      throw new ControllerApplicationException(LOGGER, "start and end timestamp must by non empty", Status.BAD_REQUEST);
    }

    int numSegments = 0;
    for (Pair<TableType, List<String>> tableTypeSegments : selectSegments(
        tableName, tableTypeStr, excludeReplacedSegments, startTimestampStr, endTimestampStr, excludeOverlapping)) {
      TableType tableType = tableTypeSegments.getLeft();
      List<String> segments = tableTypeSegments.getRight();
      numSegments += segments.size();
      if (segments.isEmpty()) {
        continue;
      }
      String tableNameWithType = TableNameBuilder.forType(tableType).tableNameWithType(tableName);
      deleteSegmentsInternal(tableNameWithType, segments, retentionPeriod, headers);
    }
    return new SuccessResponse("Deleted " + numSegments + " segments from table: " + tableName);
  }

  private void deleteSegmentsInternal(String tableNameWithType, List<String> segments,
      @Nullable String retentionPeriod, HttpHeaders headers) {
    ResourceUtils.checkMaterializedViewWrite(tableNameWithType, headers, _pinotHelixResourceManager,
        _accessControlFactory, LOGGER);
    PinotResourceManagerResponse response =
        _pinotHelixResourceManager.deleteSegments(tableNameWithType, segments, retentionPeriod);
    if (!response.isSuccessful()) {
      throw new ControllerApplicationException(LOGGER,
          "Failed to delete segments from table: " + tableNameWithType + ", error message: " + response.getMessage(),
          Status.INTERNAL_SERVER_ERROR);
    }
  }

  @GET
  @Path("segments/{tableName}/metadata")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_METADATA)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Get the server metadata for all table segments",
      notes = "Get the server metadata for all table segments. Rejected when segment replicas x (1 + columns) exceeds "
          + "maxEntries")
  public String getServerMetadata(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME") @QueryParam("type") String tableTypeStr,
      @ApiParam(value = "Segments to include (all if not specified)", allowMultiple = true) @QueryParam("segments")
      List<String> segments,
      @ApiParam(value = "Columns to include (use '*' to include all)", allowMultiple = true) @QueryParam("columns")
      List<String> columns,
      @ApiParam(value = "Max entries to fetch: one per segment plus one per (segment, column), replicas included. "
          + "Defaults to controller.segment.metadata.default.entry.limit, capped by "
          + "controller.segment.metadata.max.entry.limit")
      @QueryParam("maxEntries") @Nullable Integer maxEntries,
      @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    if (maxEntries == null) {
      maxEntries = _controllerConf.getSegmentMetadataDefaultEntryLimit();
    } else {
      int limit = _controllerConf.getSegmentMetadataMaxEntryLimit();
      if (maxEntries <= 0 || maxEntries > limit) {
        throw new ControllerApplicationException(LOGGER,
            String.format("maxEntries must be in (0, %d] (%s), got: %d", limit,
                ControllerConf.SEGMENT_METADATA_MAX_ENTRY_LIMIT, maxEntries), Status.BAD_REQUEST);
      }
    }
    String segmentCount = segments.isEmpty() ? "all" : String.valueOf(segments.size());
    LOGGER.info("Received a request to fetch metadata for {} segments for table {}", segmentCount, tableName);
    TableType tableType = Constants.validateTableType(tableTypeStr);

    String tableNameWithType =
        ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, tableType, LOGGER).get(0);
    String segmentsMetadata;
    try {
      JsonNode segmentsMetadataJson =
          getSegmentsMetadataFromServer(tableNameWithType, columns, segments, maxEntries);
      segmentsMetadata = JsonUtils.objectToPrettyString(segmentsMetadataJson);
    } catch (InvalidConfigException | IllegalArgumentException e) {
      throw new ControllerApplicationException(LOGGER, e.getMessage(), Status.BAD_REQUEST);
    } catch (IOException ioe) {
      throw new ControllerApplicationException(LOGGER, "Error parsing Pinot server response: " + ioe.getMessage(),
          Status.INTERNAL_SERVER_ERROR, ioe);
    }
    return segmentsMetadata;
  }

  @GET
  @Path("segments/{tableNameWithType}/isStale")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableNameWithType", action = Actions.Table.GET_METADATA)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Gets a list of segments that are stale from servers hosting the table",
      notes = "Gets a list of segments that are stale from servers hosting the table")
  public Map<String, TableStaleSegmentResponse> getStaleSegments(
      @ApiParam(value = "Table name with type", required = true, example = "myTable_REALTIME")
      @PathParam("tableNameWithType") String tableNameWithType, @Context HttpHeaders headers) {
    tableNameWithType = DatabaseUtils.translateTableName(tableNameWithType, headers);
    LOGGER.info("Received a request to check for segments requiring a refresh from all servers hosting segments for "
        + "table {}", tableNameWithType);
    try {
      TableMetadataReader tableMetadataReader =
          new TableMetadataReader(_executor, _connectionManager, _pinotHelixResourceManager);
      return tableMetadataReader.getStaleSegments(tableNameWithType,
          _controllerConf.getServerAdminRequestTimeoutSeconds() * 1000);
    } catch (InvalidConfigException e) {
      throw new ControllerApplicationException(LOGGER, e.getMessage(), Status.BAD_REQUEST);
    } catch (IOException ioe) {
      throw new ControllerApplicationException(LOGGER, "Error parsing Pinot server response: " + ioe.getMessage(),
          Status.INTERNAL_SERVER_ERROR, ioe);
    }
  }

  @GET
  @Path("segments/{tableName}/zkmetadata")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_METADATA)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Get the zookeeper metadata for all table segments", notes = "Get the zookeeper metadata for "
      + "all table segments")
  public Map<String, Map<String, String>> getZookeeperMetadata(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME") @QueryParam("type") String tableTypeStr, @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    LOGGER.info("Received a request to fetch zookeeper metadata for all segments for table {}", tableName);
    TableType tableType = Constants.validateTableType(tableTypeStr);

    String tableNameWithType =
        ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, tableType, LOGGER).get(0);
    Map<String, Map<String, String>> segmentToMetadataMap = new HashMap<>();
    List<SegmentZKMetadata> segmentZKMetadataList =
        _pinotHelixResourceManager.getSegmentsZKMetadata(tableNameWithType);

    for (SegmentZKMetadata segmentZKMetadata : segmentZKMetadataList) {
      segmentToMetadataMap.put(segmentZKMetadata.getSegmentName(), segmentZKMetadata.toMap());
    }
    return segmentToMetadataMap;
  }

  @GET
  @Path("segments/{tableName}/invalidPartitionMetadata")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_METADATA)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(
      value = "Get the invalid partition metadata for all table segments",
      notes = "Get the invalid partition metadata for all table segments"
  )
  public Map<String, String> getSegmentsWithInvalidPartitionMetadata(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME") @QueryParam("type") @Nullable String tableTypeStr,
      @ApiParam(value = "Partition column") @QueryParam("partitionColumn") @Nullable String partitionColumn,
      @Context HttpHeaders headers) {
    String tableNameWithType = ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager,
        DatabaseUtils.translateTableName(tableName, headers), Constants.validateTableType(tableTypeStr), LOGGER).get(0);
    LOGGER.info("Received a request to fetch invalid partition metadata for all segments for table {}",
        tableNameWithType);
    Map<String, String> segmentsWithInvalidPartitionMetadata = new HashMap<>();
    List<SegmentZKMetadata> segmentZKMetadataList = _pinotHelixResourceManager.getSegmentsZKMetadata(tableNameWithType);
    for (SegmentZKMetadata segmentZKMetadata : segmentZKMetadataList) {
      String partitionMetadataJson =
          segmentZKMetadata.getSimpleFields().get(CommonConstants.Segment.PARTITION_METADATA);
      if (!isValidPartitionMetadata(partitionMetadataJson, partitionColumn)) {
        segmentsWithInvalidPartitionMetadata.put(segmentZKMetadata.getSegmentName(), partitionMetadataJson);
      }
    }
    return segmentsWithInvalidPartitionMetadata;
  }

  /// When partition column is not specified, returns `true` when all columns within the metadata contain single
  /// partition. Treat `null` metadata as valid.
  /// When partition column is specified, return `true` when the specified column within the metadata contains single
  /// partition. Treat `null` metadata as invalid.
  private boolean isValidPartitionMetadata(@Nullable String partitionMetadataJson, @Nullable String partitionColumn) {
    if (StringUtils.isBlank(partitionColumn)) {
      partitionColumn = null;
    }
    if (partitionMetadataJson == null) {
      return partitionColumn == null;
    }
    SegmentPartitionMetadata metadata;
    try {
      metadata = SegmentPartitionMetadata.fromJsonString(partitionMetadataJson);
    } catch (Exception e) {
      return false;
    }
    if (partitionColumn == null) {
      for (ColumnPartitionMetadata columnMetadata : metadata.getColumnPartitionMap().values()) {
        if (columnMetadata.getPartitions().size() != 1) {
          return false;
        }
      }
      return true;
    }
    Set<Integer> partitions = metadata.getPartitions(partitionColumn);
    return partitions != null && partitions.size() == 1;
  }

  @GET
  @Path("segments/{tableName}/tiers")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_STORAGE_TIER)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Get storage tier for all segments in the given table", notes = "Get storage tier for all "
      + "segments in the given table")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Success"), @ApiResponse(code = 500, message = "Internal server error"),
      @ApiResponse(code = 404, message = "Table not found")
  })
  public TableTierReader.TableTierDetails getTableTiers(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME", required = true) @QueryParam("type") String tableTypeStr,
      @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    LOGGER.info("Received a request to get storage tier for all segments for table {}", tableName);
    return getTableTierInternal(tableName, null, tableTypeStr);
  }

  @GET
  @Path("segments/{tableName}/{segmentName}/tiers")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_STORAGE_TIER)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Get storage tiers for the given segment", notes = "Get storage tiers for the given segment")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Success"), @ApiResponse(code = 500, message = "Internal server error"),
      @ApiResponse(code = 404, message = "Table or segment not found")
  })
  public TableTierReader.TableTierDetails getSegmentTiers(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "Name of the segment", required = true) @PathParam("segmentName") @Encoded String segmentName,
      @ApiParam(value = "OFFLINE|REALTIME", required = true) @QueryParam("type") String tableTypeStr,
      @Context HttpHeaders headers) {
    tableName = DatabaseUtils.translateTableName(tableName, headers);
    segmentName = URIUtils.decode(segmentName);
    LOGGER.info("Received a request to get storage tier for segment {} in table {}", segmentName, tableName);
    return getTableTierInternal(tableName, segmentName, tableTypeStr);
  }

  private TableTierReader.TableTierDetails getTableTierInternal(String tableName, @Nullable String segmentName,
      @Nullable String tableTypeStr) {
    TableType tableType = Constants.validateTableType(tableTypeStr);
    Preconditions.checkNotNull(tableType, "Table type is required to get table tiers");
    String tableNameWithType =
        ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, tableType, LOGGER).get(0);
    TableTierReader tableTierReader = new TableTierReader(_executor, _connectionManager, _pinotHelixResourceManager);
    TableTierReader.TableTierDetails tableTierDetails;
    try {
      tableTierDetails = tableTierReader.getTableTierDetails(tableNameWithType, segmentName,
          _controllerConf.getServerAdminRequestTimeoutSeconds() * 1000);
    } catch (Throwable t) {
      throw new ControllerApplicationException(LOGGER, String
          .format("Failed to get tier info for segment: %s in table: %s of type: %s", segmentName, tableName,
              tableTypeStr), Status.INTERNAL_SERVER_ERROR, t);
    }
    if (segmentName != null && !tableTierDetails.getSegmentTiers().containsKey(segmentName)) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Segment: %s is not found in table: %s of type: %s", segmentName, tableName, tableTypeStr),
          Status.NOT_FOUND);
    }
    return tableTierDetails;
  }

  @Deprecated
  @GET
  @Path("segments/{tableName}/select")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableName", action = Actions.Table.GET_SEGMENT)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Get the selected segments given the (inclusive) start and (exclusive) end timestamps"
      + " in milliseconds. These timestamps will be compared against the minmax values of the time column in each"
      + " segment. If the table is a refresh use case, the value of start and end timestamp is voided,"
      + " since there is no time column for refresh use case; instead, the whole qualified segments will be returned."
      + " If no timestamps are provided, all the qualified segments will be returned."
      + " For the segments that partially belong to the time range, the boolean flag 'excludeOverlapping' is introduced"
      + " in order for user to determine whether to exclude this kind of segments in the response.",
      notes = "Get the selected segments given the start and end timestamps in milliseconds")
  public List<Map<TableType, List<String>>> getSelectedSegments(
      @ApiParam(value = "Name of the table", required = true) @PathParam("tableName") String tableName,
      @ApiParam(value = "OFFLINE|REALTIME") @QueryParam("type") String tableTypeStr,
      @ApiParam(value = "Start timestamp (inclusive) in milliseconds") @QueryParam("startTimestamp") @DefaultValue("")
      String startTimestampStr,
      @ApiParam(value = "End timestamp (exclusive) in milliseconds") @QueryParam("endTimestamp") @DefaultValue("")
      String endTimestampStr,
      @ApiParam(value = "Whether to exclude the segments overlapping with the timestamps, false by default")
      @QueryParam("excludeOverlapping") @DefaultValue("false") boolean excludeOverlapping) {
    long startTimestamp;
    long endTimestamp;
    try {
      startTimestamp = Strings.isNullOrEmpty(startTimestampStr) ? Long.MIN_VALUE : Long.parseLong(startTimestampStr);
      endTimestamp = Strings.isNullOrEmpty(endTimestampStr) ? Long.MAX_VALUE : Long.parseLong(endTimestampStr);
    } catch (NumberFormatException e) {
      throw new ControllerApplicationException(LOGGER,
          "Failed to parse the start/end timestamp. Please make sure they are in 'millisSinceEpoch' format.",
          Status.BAD_REQUEST, e);
    }
    Preconditions.checkArgument(startTimestamp < endTimestamp,
        "The value of startTimestamp should be smaller than the one of endTimestamp. Start timestamp: %d. End "
            + "timestamp: %d",
        startTimestamp, endTimestamp);

    List<String> tableNamesWithType = ResourceUtils
        .getExistingTableNamesWithType(_pinotHelixResourceManager, tableName, Constants.validateTableType(tableTypeStr),
            LOGGER);
    List<Map<TableType, List<String>>> resultList = new ArrayList<>(tableNamesWithType.size());
    for (String tableNameWithType : tableNamesWithType) {
      TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableNameWithType);
      List<String> segments =
          _pinotHelixResourceManager.getSegmentsFor(tableNameWithType, true, startTimestamp, endTimestamp,
              excludeOverlapping);
      resultList.add(Map.of(tableType, segments));
    }
    return resultList;
  }

  /// This is a helper method to get the metadata for all segments for a given table name.
  /// @param tableNameWithType name of the table along with its type
  /// @param columns name of the columns
  /// @param segments name of the segments to include in metadata
  /// @param maxEntries max entries to fetch, one per segment plus one per (segment, column), replicas included
  /// @return Map<String, String>  metadata of the table segments -> map of segment name to its metadata
  private JsonNode getSegmentsMetadataFromServer(String tableNameWithType, List<String> columns, List<String> segments,
      int maxEntries)
      throws InvalidConfigException, IOException {
    TableMetadataReader tableMetadataReader =
        new TableMetadataReader(_executor, _connectionManager, _pinotHelixResourceManager);
    return tableMetadataReader.getSegmentsMetadata(tableNameWithType, columns, segments,
        _controllerConf.getServerAdminRequestTimeoutSeconds() * 1000, maxEntries);
  }

  @POST
  @Path("/segments/{tableNameWithType}/updateZKTimeInterval")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.UPDATE_TIME_INTERVAL,
      tableScopeParam = "tableNameWithType")
  @Authenticate(AccessType.UPDATE)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Update the start and end time of the segments based on latest schema",
      notes = "Update the start and end time of the segments based on latest schema")
  @ApiResponses(value = {
      @ApiResponse(code = 200, message = "Success"),
      @ApiResponse(code = 404, message = "Table not found"),
      @ApiResponse(code = 500, message = "Internal server error")
  })
  public SuccessResponse updateTimeIntervalZK(
      @ApiParam(value = "Table name with type", required = true, example = "myTable_REALTIME")
      @PathParam("tableNameWithType") String tableNameWithType, @Context HttpHeaders headers) {
    tableNameWithType = DatabaseUtils.translateTableName(tableNameWithType, headers);
    TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableNameWithType);
    if (tableType == null) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Table type not provided with table name %s", tableNameWithType),
          Status.BAD_REQUEST);
    }
    ResourceUtils.checkMaterializedViewWrite(tableNameWithType, headers, _pinotHelixResourceManager,
        _accessControlFactory, LOGGER);
    return updateZKTimeIntervalInternal(tableNameWithType);
  }

  @DELETE
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/deleteSegmentsFromSequenceNum/{tableNameWithType}")
  @Authorize(targetType = TargetType.TABLE, paramName = "tableNameWithType", action = Actions.Table.DELETE_SEGMENT)
  @Authenticate(AccessType.DELETE)
  @ApiOperation(value = "Delete segments from a pauseless enabled table", notes =
      "Deletes segments from a pauseless-enabled table based on the provided segment names. "
          + "For each segment provided, it identifies the partition and deletes all segments "
          + "with sequence numbers >= the provided segment in that partition. "
          + "When force flag is true, it bypasses checks for pauseless being enabled and table being paused. "
          + "The retention period controls how long deleted segments are retained before permanent removal. "
          + "It follows this precedence: input parameter → table config → cluster setting → 7d default. "
          + "Use 0d or -1d for immediate deletion without retention.")
  public String deleteSegmentsFromSequenceNum(
      @ApiParam(value = "Name of the table with type", required = true) @PathParam("tableNameWithType")
      String tableNameWithType,
      @ApiParam(value = "List of segment names. For each segment, all segments with higher sequence IDs in the same "
          + "partition will be deleted", required = true, allowMultiple = true)
      @QueryParam("segments") List<String> segments,
      @ApiParam(value = "Dry run to list the segment names that will get deleted per partition", defaultValue = "true")
      @QueryParam("dryRun") boolean dryRun,
      @ApiParam(value = "Force flag to bypass checks for pauseless being enabled and table being paused",
          defaultValue = "false") @QueryParam("force") boolean force,
      @Context HttpHeaders headers
  )
      throws JsonProcessingException {

    tableNameWithType = DatabaseUtils.translateTableName(tableNameWithType, headers);

    Preconditions.checkState(TableNameBuilder.isRealtimeTableResource(tableNameWithType),
        "Table should be a realtime table.");

    // Validate input segments
    if (segments == null || segments.isEmpty()) {
      throw new ControllerApplicationException(LOGGER, "Segment list must not be empty", Status.BAD_REQUEST);
    }

    TableConfig tableConfig = _pinotHelixResourceManager.getTableConfig(tableNameWithType);

    if (!force) {
      // Check if pauseless is enabled
      Preconditions.checkState(PauselessConsumptionUtils.isPauselessEnabled(tableConfig),
          "Pauseless is not enabled for the table " + tableNameWithType);
      // Check if the ingestion has been paused
      Preconditions.checkState(_pinotHelixResourceManager.getRealtimeSegmentManager()
          .getPauseStatusDetails(tableNameWithType)
          .getPauseFlag(), "Table " + tableNameWithType + " should be paused before deleting segments.");
    }

    IdealState idealState = _pinotHelixResourceManager.getTableIdealState(tableNameWithType);
    Preconditions.checkState(idealState != null, "Ideal State does not exist for table " + tableNameWithType);

    Set<String> idealStateSegmentsSet = idealState.getRecord().getMapFields().keySet();
    Map<Integer, LLCSegmentName> partitionToOldestSegment =
        getPartitionIDToOldestSegment(segments, idealStateSegmentsSet);
    Map<Integer, LLCSegmentName> partitionIdToLatestSegment = new HashMap<>();
    Map<Integer, Set<String>> partitionIdToSegmentsToDeleteMap =
        getPartitionIdToSegmentsToDeleteMap(partitionToOldestSegment, idealStateSegmentsSet,
            partitionIdToLatestSegment);

    Map<String, Object> response = new HashMap<>();
    Map<Integer, Object> partitionDetails = new HashMap<>();

    for (Integer partitionID : partitionToOldestSegment.keySet()) {
      Set<String> segmentsToDeleteForPartition = partitionIdToSegmentsToDeleteMap.get(partitionID);
      LLCSegmentName oldestSegment = partitionToOldestSegment.get(partitionID);
      LLCSegmentName latestSegment = partitionIdToLatestSegment.get(partitionID);

      Map<String, Object> partitionInfo = new HashMap<>();
      partitionInfo.put("segmentsToDelete", new ArrayList<>(segmentsToDeleteForPartition));
      partitionInfo.put("oldestSegment", oldestSegment.getSegmentName());
      partitionInfo.put("latestSegment", latestSegment.getSegmentName());
      partitionInfo.put("segmentCount", segmentsToDeleteForPartition.size());

      partitionDetails.put(partitionID, partitionInfo);

      // Only perform actual deletion if dryRun is false
      if (!dryRun) {
        LOGGER.info(
            "Deleting {} segments from segment: {} to segment: {} for partition: {}. Segments being deleted are: {}",
            segmentsToDeleteForPartition.size(), oldestSegment, latestSegment, partitionID,
            segmentsToDeleteForPartition);
        deleteSegmentsInternal(tableNameWithType, new ArrayList<>(segmentsToDeleteForPartition), null, headers);
      }
    }

    response.put("tableName", tableNameWithType);
    response.put("dryRun", dryRun);
    response.put("partitions", partitionDetails);

    if (dryRun) {
      response.put("message", "Dry run completed. Segments identified for deletion but not actually deleted.");
    } else {
      response.put("message", "Successfully deleted segments for table: " + tableNameWithType);
    }
    return JsonUtils.objectToString(response);
  }

  /// Identifies segments that need to be deleted based on partition and sequence ID information.
  ///
  /// For each partition in the provided partitionToOldestSegment map, this method identifies
  /// all segments with sequence IDs greater than or equal to the oldest segment's sequence ID.
  /// It also tracks the latest segment (highest sequence ID) for each partition, which is useful
  /// for logging purposes.
  ///
  /// @param partitionToOldestSegment Map of partition IDs to their corresponding oldest segment (lowest sequence ID)
  ///                                that serves as the threshold for deletion. All segments with sequence IDs
  ///                                greater than or equal to this will be selected for deletion.
  /// @param idealStateSegmentsSet The segments present in the ideal state for the table
  /// @param partitionIdToLatestSegment A map that will be populated with the latest segment (highest sequence ID)
  ///                                  for each partition. This is passed by reference and modified by this method.
  ///
  /// @return A map from partition IDs to sets of segment names that should be deleted.
  ///         Each set contains all segments with sequence IDs >= the oldest segment's sequence ID
  ///         for that particular partition.
  @VisibleForTesting
  Map<Integer, Set<String>> getPartitionIdToSegmentsToDeleteMap(
      Map<Integer, LLCSegmentName> partitionToOldestSegment,
      Set<String> idealStateSegmentsSet, Map<Integer, LLCSegmentName> partitionIdToLatestSegment) {

    // Find segments to delete (those with higher sequence numbers)
    Map<Integer, Set<String>> partitionToSegmentsToDelete = new HashMap<>();

    for (String segmentName : idealStateSegmentsSet) {
      LLCSegmentName llcSegmentName = LLCSegmentName.of(segmentName);
      if (llcSegmentName == null) {
        LOGGER.info("Skip segment: {} not in low-level consumer format", segmentName);
        continue;
      }
      int partitionId = llcSegmentName.getPartitionGroupId();

      LLCSegmentName oldestSegment = partitionToOldestSegment.get(partitionId);
      if (oldestSegment == null) {
        continue;
      }

      if (oldestSegment.getSequenceNumber() <= llcSegmentName.getSequenceNumber()) {
        partitionToSegmentsToDelete
            .computeIfAbsent(partitionId, k -> new HashSet<>())
            .add(segmentName);
      }

      // Track latest segment (segment with highest sequence ID)
      LLCSegmentName currentLatest = partitionIdToLatestSegment.get(partitionId);
      if (currentLatest == null || llcSegmentName.getSequenceNumber() > currentLatest.getSequenceNumber()) {
        partitionIdToLatestSegment.put(partitionId, llcSegmentName);
      }
    }

    return partitionToSegmentsToDelete;
  }

  @VisibleForTesting
  Map<Integer, LLCSegmentName> getPartitionIDToOldestSegment(List<String> segments, Set<String> idealStateSegmentsSet) {
    Map<Integer, LLCSegmentName> partitionToOldestSegment = new HashMap<>();

    for (String segment : segments) {
      LLCSegmentName llcSegmentName = LLCSegmentName.of(segment);
      if (llcSegmentName == null) {
        LOGGER.warn("Skip segment: {} not in low-level consumer format", segment);
        continue;
      }

      // ignore segments that are not present in the ideal state
      if (!idealStateSegmentsSet.contains(segment)) {
        LOGGER.warn("Segment: {} is not present in the ideal state", segment);
        continue;
      }
      int partitionId = llcSegmentName.getPartitionGroupId();

      LLCSegmentName currentOldest = partitionToOldestSegment.get(partitionId);
      if (currentOldest == null || llcSegmentName.getSequenceNumber() < currentOldest.getSequenceNumber()) {
        partitionToOldestSegment.put(partitionId, llcSegmentName);
      }
    }

    return partitionToOldestSegment;
  }

  /// Internal method to update schema
  /// @param tableNameWithType  name of the table
  /// @return
  private SuccessResponse updateZKTimeIntervalInternal(String tableNameWithType) {
    TableConfig tableConfig = _pinotHelixResourceManager.getTableConfig(tableNameWithType);
    if (tableConfig == null) {
      throw new ControllerApplicationException(LOGGER,
          "Failed to find table config for table: " + tableNameWithType, Status.NOT_FOUND);
    }

    Schema tableSchema = _pinotHelixResourceManager.getTableSchema(tableNameWithType);
    if (tableSchema == null) {
      throw new ControllerApplicationException(LOGGER,
          "Failed to find schema for table: " + tableNameWithType, Status.NOT_FOUND);
    }

    String timeColumn = tableConfig.getValidationConfig().getTimeColumnName();
    if (StringUtils.isEmpty(timeColumn)) {
      throw new ControllerApplicationException(LOGGER,
          "Failed to find time column for table : " + tableNameWithType, Status.NOT_FOUND);
    }

    DateTimeFieldSpec timeColumnFieldSpec = tableSchema.getSpecForTimeColumn(timeColumn);
    if (timeColumnFieldSpec == null) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Failed to find field spec for column: %s and table: %s", timeColumn, tableNameWithType),
          Status.NOT_FOUND);
    }

    try {
      _pinotHelixResourceManager.updateSegmentsZKTimeInterval(tableNameWithType, timeColumnFieldSpec);
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER,
          String.format("Failed to update time interval zk metadata for table %s", tableNameWithType),
          Status.INTERNAL_SERVER_ERROR, e);
    }
    return new SuccessResponse("Successfully updated time interval zk metadata for table: " + tableNameWithType);
  }

  private List<Pair<TableType, List<String>>> selectSegments(
      String tableName, String tableTypeStr, boolean excludeReplacedSegments, String startTimestampStr,
      String endTimestampStr, boolean excludeOverlapping) {
    long startTimestamp;
    long endTimestamp;
    try {
      startTimestamp = Strings.isNullOrEmpty(startTimestampStr) ? Long.MIN_VALUE : Long.parseLong(startTimestampStr);
      endTimestamp = Strings.isNullOrEmpty(endTimestampStr) ? Long.MAX_VALUE : Long.parseLong(endTimestampStr);
    } catch (NumberFormatException e) {
      throw new ControllerApplicationException(LOGGER,
          "Failed to parse the start/end timestamp. Please make sure they are in 'millisSinceEpoch' format.",
          Status.BAD_REQUEST, e);
    }
    Preconditions.checkArgument(startTimestamp < endTimestamp,
        "The value of startTimestamp should be smaller than the one of endTimestamp. Start timestamp: %d. End "
            + "timestamp: %d", startTimestamp, endTimestamp);

    List<String> tableNamesWithType = ResourceUtils.getExistingTableNamesWithType(_pinotHelixResourceManager, tableName,
        Constants.validateTableType(tableTypeStr), LOGGER);
    List<Pair<TableType, List<String>>> resultList = new ArrayList<>(tableNamesWithType.size());
    for (String tableNameWithType : tableNamesWithType) {
      TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableNameWithType);
      List<String> segments =
          _pinotHelixResourceManager.getSegmentsFor(tableNameWithType, excludeReplacedSegments, startTimestamp,
              endTimestamp, excludeOverlapping);
      resultList.add(Pair.of(tableType, segments));
    }
    return resultList;
  }
}
