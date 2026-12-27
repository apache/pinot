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
package org.apache.pinot.common.messages;

import com.google.common.base.Preconditions;
import java.util.List;
import java.util.UUID;
import javax.annotation.Nullable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.helix.model.Message;
import org.apache.helix.zookeeper.datamodel.ZNRecord;


/// This Helix message is sent from the controller to the servers when a request is received to reload an existing
/// segment.
public class SegmentReloadMessage extends Message {
  public static final String RELOAD_SEGMENT_MSG_SUB_TYPE = "RELOAD_SEGMENT";

  private static final String FORCE_DOWNLOAD_KEY = "forceDownload";
  private static final String ONLY_IF_NEEDED_KEY = "onlyIfNeeded";
  private static final String REPAIR_KEY = "repair";
  private static final String SEGMENT_NAMES = "segmentNames";
  private static final String RELOAD_JOB_ID_KEY = "reloadJobId";

  /// This msg asks server to reload all segments in the given a table.
  ///
  /// @param tableNameWithType the table where the segments are from.
  /// @param forceDownload     whether to download segments from deep store when reloading.
  public SegmentReloadMessage(String tableNameWithType, boolean forceDownload) {
    this(tableNameWithType, null, forceDownload);
  }

  /// This msg asks server to reload a list of specified segments in the given a table.
  ///
  /// @param tableNameWithType the table where the segments are from.
  /// @param segmentNames      a list of specified segments to reload, or null for all segments.
  /// @param forceDownload     whether to download segments from deep store when reloading.
  public SegmentReloadMessage(String tableNameWithType, @Nullable List<String> segmentNames, boolean forceDownload) {
    this(tableNameWithType, segmentNames, forceDownload, null);
  }

  /// This msg asks server to reload a list of specified segments with an explicit reload job id.
  ///
  /// @param tableNameWithType the table where the segments are from.
  /// @param segmentNames      a list of specified segments to reload, or null for all segments.
  /// @param forceDownload     whether to download segments from deep store when reloading.
  /// @param reloadJobId       reload job id to associate with the reload operation
  public SegmentReloadMessage(String tableNameWithType, @Nullable List<String> segmentNames, boolean forceDownload,
      @Nullable String reloadJobId) {
    this(tableNameWithType, segmentNames, forceDownload, false, reloadJobId);
  }

  /// This msg asks server to reload a list of specified segments with an explicit reload job id.
  ///
  /// @param tableNameWithType the table where the segments are from.
  /// @param segmentNames      a list of specified segments to reload, or null for all segments.
  /// @param forceDownload     whether to download segments from deep store when reloading.
  /// @param onlyIfNeeded      whether to reload only the segments whose loaded copy is out of date (CRC change, tier
  ///                          change or preprocessing needed). Ignored when `forceDownload` is true. Servers that do
  ///                          not recognize this field reload every targeted segment.
  /// @param reloadJobId       reload job id to associate with the reload operation
  public SegmentReloadMessage(String tableNameWithType, @Nullable List<String> segmentNames, boolean forceDownload,
      boolean onlyIfNeeded, @Nullable String reloadJobId) {
    this(tableNameWithType, segmentNames, forceDownload, onlyIfNeeded, false, reloadJobId);
  }

  /// Same as above, and when `repair` is true the server rebuilds each segment's upsert metadata from its rows
  /// instead of keeping it, and skips no segment. Servers that do not recognize this field do a plain reload.
  public SegmentReloadMessage(String tableNameWithType, @Nullable List<String> segmentNames, boolean forceDownload,
      boolean onlyIfNeeded, boolean repair, @Nullable String reloadJobId) {
    super(MessageType.USER_DEFINE_MSG, UUID.randomUUID().toString());
    setResourceName(tableNameWithType);
    setMsgSubType(RELOAD_SEGMENT_MSG_SUB_TYPE);
    // Give it infinite time to process the message, as long as session is alive
    setExecutionTimeout(-1);

    ZNRecord znRecord = getRecord();

    // Persisting the msg ID as the reload job ID.
    znRecord.setSimpleField(RELOAD_JOB_ID_KEY, getMsgId());
    if (reloadJobId != null) {
      znRecord.setSimpleField(RELOAD_JOB_ID_KEY, reloadJobId);
    }

    znRecord.setBooleanField(FORCE_DOWNLOAD_KEY, forceDownload);
    if (onlyIfNeeded) {
      znRecord.setBooleanField(ONLY_IF_NEEDED_KEY, true);
    }
    if (repair) {
      znRecord.setBooleanField(REPAIR_KEY, true);
    }
    if (CollectionUtils.isNotEmpty(segmentNames)) {
      // TODO: use the new List field and deprecate the partition name in next release.
      setPartitionName(segmentNames.get(0));
      znRecord.setListField(SEGMENT_NAMES, segmentNames);
    }
  }

  public SegmentReloadMessage(Message message) {
    super(message.getRecord());
    String msgSubType = message.getMsgSubType();
    Preconditions.checkArgument(msgSubType.equals(RELOAD_SEGMENT_MSG_SUB_TYPE),
        "Invalid message sub type: " + msgSubType + " for SegmentReloadMessage");
  }

  public boolean shouldForceDownload() {
    return getRecord().getBooleanField(FORCE_DOWNLOAD_KEY, false);
  }

  public boolean shouldReloadOnlyIfNeeded() {
    return getRecord().getBooleanField(ONLY_IF_NEEDED_KEY, false);
  }

  /// Whether the server must rebuild the upsert metadata of each reloaded segment. A message from an older controller
  /// has no such field and reads as false.
  public boolean shouldRepair() {
    return getRecord().getBooleanField(REPAIR_KEY, false);
  }

  @Nullable
  public List<String> getSegmentList() {
    return getRecord().getListField(SEGMENT_NAMES);
  }

  /// Gets the reload job ID that was assigned when this reload operation was initiated on the controller.
  /// This ID is preserved in the message payload and survives Helix's message cloning during distribution.
  ///
  /// @return the reload job ID, or null if not set (for backward compatibility with old messages)
  @Nullable
  public String getReloadJobId() {
    return getRecord().getSimpleField(RELOAD_JOB_ID_KEY);
  }
}
