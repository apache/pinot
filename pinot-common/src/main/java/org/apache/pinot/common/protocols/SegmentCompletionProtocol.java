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
package org.apache.pinot.common.protocols;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.spi.utils.JsonUtils;


/*
 * This class encapsulates the segment completion protocol used by the server and the controller for
 * low-level consumer realtime segments. The protocol has a SegmentConsumedRequest and a split-commit request
 * sequence (SegmentCommitStartRequest, segment upload, SegmentCommitEndWithMetadataRequest). It has a response that
 * may contain different status codes depending on the state machine that the controller drives for that segment. All
 * responses have two elements -- status and an offset.
 *
 * The overall idea is that when a server has completed consuming a segment until the "end criteria" that
 * is set (in the table configuration), it sends a SegmentConsumedRequest to the controller (leader).  The
 * controller may respond with a HOLD, asking the server to NOT consume any new messages, but get back
 * to the controller after a while.
 *
 * Meanwhile, the controller co-ordinates the SegmentConsumedRequest messages from replicas and selects a server
 * to commit the segment. The selected server commits the segment via the split-commit sequence: it sends a
 * SegmentCommitStartRequest, uploads the completed segment, and finishes with a SegmentCommitEndWithMetadataRequest.
 *
 * The controller may respond with a failure for this commit message, but on success, the controller changes the
 * segment state to ONLINE in idealstate, and adds new CONSUMING segments as well.
 *
 * For details see the design document
 * https://cwiki.apache.org/confluence/display/PINOT/Consuming+and+Indexing+rows+in+Realtime
 */
public class SegmentCompletionProtocol {
  private SegmentCompletionProtocol() {
  }

  /// MAX_HOLD_TIME_MS is the maximum time (msecs) for which a server will be in HOLDING state, after which it will
  /// send in a SegmentConsumedRequest with its current offset in the stream.
  public static final long MAX_HOLD_TIME_MS = 3000;
  /// MAX_SEGMENT_COMMIT_TIME_MS is the longest time (msecs) a server will take to complete building a segment and
  /// committing
  /// it  (via a SegmentCommit message) after the server has been notified that it is the committer.
  private static final int DEFAULT_MAX_SEGMENT_COMMIT_TIME_SEC = 120;
  private static long _maxSegmentCommitTimeMs =
      TimeUnit.MILLISECONDS.convert(DEFAULT_MAX_SEGMENT_COMMIT_TIME_SEC, TimeUnit.SECONDS);

  public enum ControllerResponseStatus {
    /// Never sent by the controller, but locally used by server when sending a request fails
    NOT_SENT,

    /// Server should start the split-commit sequence (SegmentCommitStartRequest) after processing this response
    COMMIT,

    /// Server should send SegmentConsumedRequest after waiting for less than MAX_HOLD_TIME_MS
    HOLD,

    /// Server should consume stream events to catch up to the offset contained in this response
    CATCH_UP,

    /// Server should discard the rows in memory
    DISCARD,

    /// Server should build a segment out of the rows in memory, and replace in-memory rows with the segment built
    KEEP,

    /// Server should locate the current controller leader and re-send the message
    NOT_LEADER,

    /// Commit failed. Server should go back to HOLDING state and re-start with the SegmentConsumed message
    FAILED,

    /// Commit succeeded, behave exactly like KEEP
    COMMIT_SUCCESS,

    /// Never sent by the controller, but locally used by the controller during the segmentCommit() processing
    COMMIT_CONTINUE,

    /// Sent by controller as an acknowledgement to the SegmentStoppedConsuming message
    PROCESSED,

    /// Sent by controller as an acknowledgement during split commit for successful segment upload
    UPLOAD_SUCCESS,
  }

  public static final String STATUS_KEY = "status";
  // Sent by controller in COMMIT message
  public static final String BUILD_TIME_KEY = "buildTimeSec";
  public static final String COMMIT_TYPE_KEY = "isSplitCommitType";
  public static final String SEGMENT_LOCATION_KEY = "segmentLocation";
  public static final String CONTROLLER_VIP_URL_KEY = "controllerVipUrl";
  public static final String STREAM_PARTITION_MSG_OFFSET_KEY = "streamPartitionMsgOffset";

  public static final String MSG_TYPE_CONSUMED = "segmentConsumed";
  // The non-split-commit endpoint is gone, but this message type remains as the segment-completion FSM lookup key.
  public static final String MSG_TYPE_COMMIT = "segmentCommit";
  public static final String MSG_TYPE_COMMIT_START = "segmentCommitStart";
  public static final String MSG_TYPE_SEGMENT_UPLOAD = "segmentUpload";
  public static final String MSG_TYPE_COMMIT_END_METADATA = "segmentCommitEndWithMetadata";
  public static final String MSG_TYPE_STOPPED_CONSUMING = "segmentStoppedConsuming";
  public static final String MSG_TYPE_EXTEND_BUILD_TIME = "extendBuildTime";
  public static final String MSG_TYPE_BUILD_DETERMINISTIC_FAILURE = "segmentBuildDeterministicFailure";

  public static final String PARAM_SEGMENT_LOCATION = "location";
  public static final String PARAM_METADATA_TAR_LOCATION = "metadataTarLocation";
  public static final String PARAM_SEGMENT_NAME = "name";
  public static final String PARAM_STREAM_PARTITION_MSG_OFFSET = "streamPartitionMsgOffset";
  public static final String PARAM_INSTANCE_ID = "instance";
  public static final String PARAM_MEMORY_USED_BYTES = "memoryUsedBytes";
  public static final String PARAM_SEGMENT_SIZE_BYTES = "segmentSizeBytes";
  public static final String PARAM_REASON = "reason";
  public static final String PARAM_REASON_CODE = "reasonCode";
  // Sent by servers to request additional time to build
  public static final String PARAM_EXTRA_TIME_SEC = "extraTimeSec";
  // Sent by servers to indicate the number of rows read so far
  public static final String PARAM_ROW_COUNT = "rowCount";
  // Time taken to build segment
  public static final String PARAM_BUILD_TIME_MILLIS = "buildTimeMillis";
  // Time taken to wait for build to start.
  public static final String PARAM_WAIT_TIME_MILLIS = "waitTimeMillis";

  // Stop reason sent by server as max num rows reached
  public static final String REASON_ROW_LIMIT = "rowLimit";
  // Stop reason sent by server as max time reached
  public static final String REASON_TIME_LIMIT = "timeLimit";
  // Stop reason sent by server as end of partitionGroup reached
  public static final String REASON_END_OF_PARTITION_GROUP = "endOfPartitionGroup";
  // Stop reason sent by server as force commit message received
  public static final String REASON_FORCE_COMMIT_MESSAGE_RECEIVED = "forceCommitMessageReceived";
  // Stop reason sent by server as mutable index cannot consume more rows
  // (like size reaching close to its limit or number of col values for a col is about to overflow int max)
  public static final String REASON_INDEX_CAPACITY_THRESHOLD_BREACHED = "indexCapacityThresholdBreached";

  /// Stable wire codes for server stop reasons.
  ///
  /// Numeric IDs are part of the segment-completion protocol and must remain unique, stable, and non-reusable.
  /// Controllers ignore unknown numeric `reasonCode` values and fall back to the retained legacy `reason` value.
  /// When both a known `reasonCode` and a legacy `reason` are present, the numeric code takes precedence and
  /// normalizes the legacy reason string carried through the request params.
  public enum ReasonCode {
    ROW_LIMIT(100, REASON_ROW_LIMIT),
    TIME_LIMIT(110, REASON_TIME_LIMIT),
    END_OF_PARTITION_GROUP(120, REASON_END_OF_PARTITION_GROUP),
    FORCE_COMMIT_MESSAGE_RECEIVED(130, REASON_FORCE_COMMIT_MESSAGE_RECEIVED),
    INDEX_CAPACITY_THRESHOLD_BREACHED(140, REASON_INDEX_CAPACITY_THRESHOLD_BREACHED);

    private static final Map<Integer, ReasonCode> BY_ID = new HashMap<>();

    static {
      for (ReasonCode value : values()) {
        BY_ID.put(value.getId(), value);
      }
    }

    private final int _id;
    private final String _reason;

    ReasonCode(int id, String reason) {
      _id = id;
      _reason = reason;
    }

    public int getId() {
      return _id;
    }

    public String getReason() {
      return _reason;
    }

    @Nullable
    public static ReasonCode fromCode(int reasonCode) {
      return BY_ID.get(reasonCode);
    }

    @Nullable
    public static ReasonCode fromReason(@Nullable String reason) {
      if (reason == null) {
        return null;
      }
      for (ReasonCode value : values()) {
        if (value.getReason().equals(reason)) {
          return value;
        }
      }
      return null;
    }
  }

  // Canned responses
  public static final Response RESP_NOT_LEADER =
      new Response(new Response.Params().withStatus(ControllerResponseStatus.NOT_LEADER));
  public static final Response RESP_FAILED =
      new Response(new Response.Params().withStatus(ControllerResponseStatus.FAILED));
  public static final Response RESP_DISCARD =
      new Response(new Response.Params().withStatus(ControllerResponseStatus.DISCARD));
  public static final Response RESP_COMMIT_SUCCESS =
      new Response(new Response.Params().withStatus(ControllerResponseStatus.COMMIT_SUCCESS));
  public static final Response RESP_COMMIT_CONTINUE =
      new Response(new Response.Params().withStatus(ControllerResponseStatus.COMMIT_CONTINUE));
  public static final Response RESP_PROCESSED =
      new Response(new Response.Params().withStatus(ControllerResponseStatus.PROCESSED));
  public static final Response RESP_NOT_SENT =
      new Response(new Response.Params().withStatus(ControllerResponseStatus.NOT_SENT));

  private static final long MEMORY_USED_BYTES_DEFAULT = -1L;
  private static final int NUM_ROWS_DEFAULT = -1;
  private static final long SEGMENT_SIZE_BYTES_DEFAULT = -1L;
  private static final long BUILD_TIME_MILLIS_DEFAULT = -1L;
  private static final long WAIT_TIME_MILLIS_DEFAULT = -1L;

  public static long getMaxSegmentCommitTimeMs() {
    return _maxSegmentCommitTimeMs;
  }

  public static void setMaxSegmentCommitTimeMs(long commitTimeMs) {
    _maxSegmentCommitTimeMs = commitTimeMs;
  }

  public static int getDefaultMaxSegmentCommitTimeSeconds() {
    return DEFAULT_MAX_SEGMENT_COMMIT_TIME_SEC;
  }

  public static abstract class Request {
    final Params _params;
    final String _msgType;

    private Request(Params params, String msgType) {
      _params = params;
      _msgType = msgType;
    }

    public String getUrl(String hostPort, String protocol) {

      Map<String, String> params = new HashMap<>();
      params.put(PARAM_SEGMENT_NAME, _params.getSegmentName());
      params.put(PARAM_INSTANCE_ID, _params.getInstanceId());
      if (_params.getReason() != null) {
        params.put(PARAM_REASON, _params.getReason());
      }
      if (_params.getReasonCode() != null) {
        params.put(PARAM_REASON_CODE, String.valueOf(_params.getReasonCode().getId()));
      }
      if (_params.getBuildTimeMillis() > 0) {
        params.put(PARAM_BUILD_TIME_MILLIS, String.valueOf(_params.getBuildTimeMillis()));
      }
      if (_params.getWaitTimeMillis() > 0) {
        params.put(PARAM_WAIT_TIME_MILLIS, String.valueOf(_params.getWaitTimeMillis()));
      }
      if (_params.getExtraTimeSec() > 0) {
        params.put(PARAM_EXTRA_TIME_SEC, String.valueOf(_params.getExtraTimeSec()));
      }
      if (_params.getMemoryUsedBytes() > 0) {
        params.put(PARAM_MEMORY_USED_BYTES, String.valueOf(_params.getMemoryUsedBytes()));
      }
      if (_params.getSegmentSizeBytes() > 0) {
        params.put(PARAM_SEGMENT_SIZE_BYTES, String.valueOf(_params.getSegmentSizeBytes()));
      }
      if (_params.getNumRows() > 0) {
        params.put(PARAM_ROW_COUNT, String.valueOf(_params.getNumRows()));
      }
      if (_params.getSegmentLocation() != null) {
        params.put(PARAM_SEGMENT_LOCATION, _params.getSegmentLocation());
      }
      if (_params.getMetadataTarLocation() != null) {
        params.put(PARAM_METADATA_TAR_LOCATION, _params.getMetadataTarLocation());
      }
      if (_params.getStreamPartitionMsgOffset() != null) {
        params.put(PARAM_STREAM_PARTITION_MSG_OFFSET, _params.getStreamPartitionMsgOffset());
      }
      return URIUtils.buildURI(protocol, hostPort, _msgType, params).toString();
    }

    public static class Params {
      private String _segmentName;
      private String _instanceId;
      @Nullable
      private String _reason;
      @Nullable
      private ReasonCode _reasonCode;
      @Nullable
      private ReasonCode _explicitReasonCode;
      private int _numRows;
      private long _buildTimeMillis;
      private long _waitTimeMillis;
      private int _extraTimeSec;
      private String _segmentLocation;
      private String _metadataTarLocation;
      private long _memoryUsedBytes;
      private long _segmentSizeBytes;
      private String _streamPartitionMsgOffset;

      public Params() {
        _segmentName = "UNKNOWN_SEGMENT";
        _instanceId = "UNKNOWN_INSTANCE";
        _numRows = NUM_ROWS_DEFAULT;
        _buildTimeMillis = BUILD_TIME_MILLIS_DEFAULT;
        _waitTimeMillis = WAIT_TIME_MILLIS_DEFAULT;
        _extraTimeSec = -1;
        _segmentLocation = null;
        _metadataTarLocation = null;
        _memoryUsedBytes = MEMORY_USED_BYTES_DEFAULT;
        _segmentSizeBytes = SEGMENT_SIZE_BYTES_DEFAULT;
        _streamPartitionMsgOffset = null;
        _reason = null;
        _reasonCode = null;
        _explicitReasonCode = null;
      }

      public Params(Params params) {
        _segmentName = params.getSegmentName();
        _instanceId = params.getInstanceId();
        _numRows = params.getNumRows();
        _buildTimeMillis = params.getBuildTimeMillis();
        _waitTimeMillis = params.getWaitTimeMillis();
        _extraTimeSec = params.getExtraTimeSec();
        _segmentLocation = params.getSegmentLocation();
        _metadataTarLocation = params.getMetadataTarLocation();
        _memoryUsedBytes = params.getMemoryUsedBytes();
        _segmentSizeBytes = params.getSegmentSizeBytes();
        _streamPartitionMsgOffset = params.getStreamPartitionMsgOffset();
        _reason = params.getReason();
        _reasonCode = params.getReasonCode();
        _explicitReasonCode = params.getExplicitReasonCode();
      }

      public Params withSegmentName(String segmentName) {
        _segmentName = segmentName;
        return this;
      }

      public Params withInstanceId(String instanceId) {
        _instanceId = instanceId;
        return this;
      }

      public Params withReason(@Nullable String reason) {
        _reason = reason;
        _reasonCode = ReasonCode.fromReason(reason);
        _explicitReasonCode = null;
        return this;
      }

      /// Resolves the `reasonCode` query parameter. Missing or unknown values are ignored so the retained legacy
      /// `reason` can continue to be used as fallback, while [#getExplicitReasonCode()] remains `null`.
      public Params withReasonCodeParam(@Nullable Integer reasonCode) {
        ReasonCode parsedReasonCode = reasonCode != null ? ReasonCode.fromCode(reasonCode) : null;
        if (parsedReasonCode != null) {
          return withReasonCode(parsedReasonCode);
        }
        return this;
      }

      /// Sets the typed stop reason. A known code also sets the legacy reason string so older controllers can ignore
      /// `reasonCode` and still use `reason`. Passing `null` clears only the typed code.
      public Params withReasonCode(@Nullable ReasonCode reasonCode) {
        _reasonCode = reasonCode;
        _explicitReasonCode = reasonCode;
        if (reasonCode != null) {
          _reason = reasonCode.getReason();
        }
        return this;
      }

      public Params withNumRows(int numRows) {
        _numRows = numRows;
        return this;
      }

      public Params withBuildTimeMillis(long buildTimeMillis) {
        _buildTimeMillis = buildTimeMillis;
        return this;
      }

      public Params withWaitTimeMillis(long waitTimeMillis) {
        _waitTimeMillis = waitTimeMillis;
        return this;
      }

      public Params withExtraTimeSec(int extraTimeSec) {
        _extraTimeSec = extraTimeSec;
        return this;
      }

      public Params withSegmentLocation(String segmentLocation) {
        _segmentLocation = segmentLocation;
        return this;
      }

      public Params withMetadataTarLocation(String metadataTarLocation) {
        _metadataTarLocation = metadataTarLocation;
        return this;
      }

      public Params withMemoryUsedBytes(long memoryUsedBytes) {
        _memoryUsedBytes = memoryUsedBytes;
        return this;
      }

      public Params withSegmentSizeBytes(long segmentSizeBytes) {
        _segmentSizeBytes = segmentSizeBytes;
        return this;
      }

      public Params withStreamPartitionMsgOffset(String offset) {
        _streamPartitionMsgOffset = offset;
        return this;
      }

      public String getSegmentName() {
        return _segmentName;
      }

      @Nullable
      public String getReason() {
        return _reason;
      }

      @Nullable
      public ReasonCode getReasonCode() {
        return _reasonCode;
      }

      /// Returns the typed stop reason only when explicitly supplied via `reasonCode` or [#withReasonCode(ReasonCode)],
      /// or `null` when only inferred from the legacy `reason` string.
      @Nullable
      public ReasonCode getExplicitReasonCode() {
        return _explicitReasonCode;
      }

      public String getInstanceId() {
        return _instanceId;
      }

      public int getNumRows() {
        return _numRows;
      }

      public long getBuildTimeMillis() {
        return _buildTimeMillis;
      }

      public long getWaitTimeMillis() {
        return _waitTimeMillis;
      }

      public int getExtraTimeSec() {
        return _extraTimeSec;
      }

      public String getSegmentLocation() {
        return _segmentLocation;
      }

      public String getMetadataTarLocation() {
        return _metadataTarLocation;
      }

      public long getMemoryUsedBytes() {
        return _memoryUsedBytes;
      }

      public long getSegmentSizeBytes() {
        return _segmentSizeBytes;
      }

      public String getStreamPartitionMsgOffset() {
        return _streamPartitionMsgOffset;
      }

      public String toString() {
        return "Segment name: " + _segmentName
            + ",Instance Id: " + _instanceId
            + ",Reason: " + _reason
            + ",ReasonCode: " + _reasonCode
            + ",NumRows: " + _numRows
            + ",BuildTimeMillis: " + _buildTimeMillis
            + ",WaitTimeMillis: " + _waitTimeMillis
            + ",ExtraTimeSec: " + _extraTimeSec
            + ",SegmentLocation: " + _segmentLocation
            + ",MetadataTarLocation: " + _metadataTarLocation
            + ",MemoryUsedBytes: " + _memoryUsedBytes
            + ",SegmentSizeBytes: " + _segmentSizeBytes
            + ",StreamPartitionMsgOffset: " + _streamPartitionMsgOffset;
      }
    }
  }

  public static class ExtendBuildTimeRequest extends Request {
    public ExtendBuildTimeRequest(Params params) {
      super(params, MSG_TYPE_EXTEND_BUILD_TIME);
    }
  }

  public static class SegmentConsumedRequest extends Request {
    public SegmentConsumedRequest(Params params) {
      super(params, MSG_TYPE_CONSUMED);
    }
  }

  public static class SegmentCommitStartRequest extends Request {
    public SegmentCommitStartRequest(Params params) {
      super(params, MSG_TYPE_COMMIT_START);
    }
  }

  public static class SegmentCommitUploadRequest extends Request {
    public SegmentCommitUploadRequest(Params params) {
      super(params, MSG_TYPE_SEGMENT_UPLOAD);
    }
  }

  public static class SegmentCommitEndWithMetadataRequest extends Request {
    public SegmentCommitEndWithMetadataRequest(Params params) {
      super(params, MSG_TYPE_COMMIT_END_METADATA);
    }
  }

  public static class SegmentStoppedConsuming extends Request {
    public SegmentStoppedConsuming(Params params) {
      super(params, MSG_TYPE_STOPPED_CONSUMING);
    }
  }

  public static class SegmentCannotBuildRequest extends Request {
    public SegmentCannotBuildRequest(Params params) {
      super(params, MSG_TYPE_BUILD_DETERMINISTIC_FAILURE);
    }
  }

  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Response {
    private ControllerResponseStatus _status;
    private long _buildTimeSeconds = -1;
    private String _segmentLocation;
    private String _controllerVipUrl;
    private String _streamPartitionMsgOffset;

    public Response() {
    }

    public Response(Params params) {
      _status = params.getStatus();
      _buildTimeSeconds = params.getBuildTimeSeconds();
      _segmentLocation = params.getSegmentLocation();
      _controllerVipUrl = params.getControllerVipUrl();
      _streamPartitionMsgOffset = params.getStreamPartitionMsgOffset();
    }

    @JsonProperty(STATUS_KEY)
    public ControllerResponseStatus getStatus() {
      return _status;
    }

    @JsonProperty(STATUS_KEY)
    public void setStatus(ControllerResponseStatus status) {
      _status = status;
    }

    // This method is called in the server when the controller responds with
    // CATCH_UP response to segmentConsumed() API.
    @JsonProperty(STREAM_PARTITION_MSG_OFFSET_KEY)
    public String getStreamPartitionMsgOffset() {
      return _streamPartitionMsgOffset;
    }

    public void setStreamPartitionMsgOffset(String streamPartitionMsgOffset) {
      _streamPartitionMsgOffset = streamPartitionMsgOffset;
    }

    @JsonProperty(BUILD_TIME_KEY)
    public long getBuildTimeSeconds() {
      return _buildTimeSeconds;
    }

    @JsonProperty(BUILD_TIME_KEY)
    public void setBuildTimeSeconds(long buildTimeSeconds) {
      _buildTimeSeconds = buildTimeSeconds;
    }

    // Always return true for backward compatibility. Deprecated in 1.0
    @Deprecated
    @JsonProperty(COMMIT_TYPE_KEY)
    public boolean isSplitCommit() {
      return true;
    }

    @JsonProperty(CONTROLLER_VIP_URL_KEY)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getControllerVipUrl() {
      return _controllerVipUrl;
    }

    @JsonProperty(CONTROLLER_VIP_URL_KEY)
    public void setControllerVipUrl(String controllerVipUrl) {
      _controllerVipUrl = controllerVipUrl;
    }

    @JsonProperty(SEGMENT_LOCATION_KEY)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String getSegmentLocation() {
      return _segmentLocation;
    }

    @JsonProperty(SEGMENT_LOCATION_KEY)
    public void setSegmentLocation(String segmentLocation) {
      _segmentLocation = segmentLocation;
    }

    public String toJsonString() {
      try {
        return JsonUtils.objectToString(this);
      } catch (JsonProcessingException e) {
        throw new RuntimeException(e);
      }
    }

    public static Response fromJsonString(String jsonString) {
      try {
        return JsonUtils.stringToObject(jsonString, Response.class);
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }

    public static class Params {
      private ControllerResponseStatus _status;
      private long _buildTimeSeconds;
      private String _segmentLocation;
      private String _controllerVipUrl;
      private String _streamPartitionMsgOffset;

      public Params() {
        _status = ControllerResponseStatus.FAILED;
        _buildTimeSeconds = -1;
        _segmentLocation = null;
        _controllerVipUrl = null;
        _streamPartitionMsgOffset = null;
      }

      public Params withStatus(ControllerResponseStatus status) {
        _status = status;
        return this;
      }

      public Params withBuildTimeSeconds(long buildTimeSeconds) {
        _buildTimeSeconds = buildTimeSeconds;
        return this;
      }

      public Params withControllerVipUrl(String controllerVipUrl) {
        _controllerVipUrl = controllerVipUrl;
        return this;
      }

      public Params withSegmentLocation(String segmentLocation) {
        _segmentLocation = segmentLocation;
        return this;
      }

      public Params withStreamPartitionMsgOffset(String streamPartitionMsgOffset) {
        _streamPartitionMsgOffset = streamPartitionMsgOffset;
        return this;
      }

      public ControllerResponseStatus getStatus() {
        return _status;
      }

      public long getBuildTimeSeconds() {
        return _buildTimeSeconds;
      }

      public String getSegmentLocation() {
        return _segmentLocation;
      }

      public String getControllerVipUrl() {
        return _controllerVipUrl;
      }

      public String getStreamPartitionMsgOffset() {
        return _streamPartitionMsgOffset;
      }
    }
  }
}
