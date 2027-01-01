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

import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.controller.helix.core.realtime.SegmentCompletionManager;
import org.apache.pinot.controller.helix.core.realtime.segment.CommittingSegmentDescriptor;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;


/// Tests reason-code binding at the segment-completion REST resource boundary.
public class LLCSegmentCompletionHandlersTest {
  private static final String INSTANCE_ID = "Server_localhost_8099";
  private static final String SEGMENT_NAME = "foo__0__0__12345Z";
  private static final String OFFSET = "7000";

  @Test
  public void testSegmentCommitStartBindsReasonAndReasonCode() {
    SegmentCompletionManager segmentCompletionManager = mock(SegmentCompletionManager.class);
    when(segmentCompletionManager.segmentCommitStart(any())).thenReturn(SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
    LLCSegmentCompletionHandlers handler = new LLCSegmentCompletionHandlers();
    handler._segmentCompletionManager = segmentCompletionManager;

    handler.segmentCommitStart(INSTANCE_ID, SEGMENT_NAME, OFFSET, 4000, 1000, 2000, 6000, 5000, "legacyReason", 100);

    SegmentCompletionProtocol.Request.Params params = captureSegmentCommitStartParams(segmentCompletionManager);
    assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_ROW_LIMIT);
    assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.ROW_LIMIT);
    assertEquals(params.getExplicitReasonCode(), SegmentCompletionProtocol.ReasonCode.ROW_LIMIT);
  }

  @Test
  public void testSegmentCommitStartFallsBackToLegacyReasonForUnknownCode() {
    SegmentCompletionManager segmentCompletionManager = mock(SegmentCompletionManager.class);
    when(segmentCompletionManager.segmentCommitStart(any())).thenReturn(SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
    LLCSegmentCompletionHandlers handler = new LLCSegmentCompletionHandlers();
    handler._segmentCompletionManager = segmentCompletionManager;

    handler.segmentCommitStart(INSTANCE_ID, SEGMENT_NAME, OFFSET, 4000, 1000, 2000, 6000, 5000,
        SegmentCompletionProtocol.REASON_TIME_LIMIT, 999);

    SegmentCompletionProtocol.Request.Params params = captureSegmentCommitStartParams(segmentCompletionManager);
    assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_TIME_LIMIT);
    assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.TIME_LIMIT);
    assertNull(params.getExplicitReasonCode());
  }

  @Test
  public void testSegmentCommitStartDistinguishesExplicitEndOfPartitionGroupCodeFromLegacyReason() {
    SegmentCompletionManager legacyManager = mock(SegmentCompletionManager.class);
    when(legacyManager.segmentCommitStart(any())).thenReturn(SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
    LLCSegmentCompletionHandlers legacyHandler = new LLCSegmentCompletionHandlers();
    legacyHandler._segmentCompletionManager = legacyManager;

    // Pre-1.7.0 servers send only reason=endOfPartitionGroup without reasonCode
    legacyHandler.segmentCommitStart(INSTANCE_ID, SEGMENT_NAME, OFFSET, 4000, 1000, 2000, 6000, 5000,
        SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP, null);

    SegmentCompletionProtocol.Request.Params legacyParams = captureSegmentCommitStartParams(legacyManager);
    assertEquals(legacyParams.getReason(), SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP);
    assertEquals(legacyParams.getReasonCode(), SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);
    assertNull(legacyParams.getExplicitReasonCode());
    CommittingSegmentDescriptor legacyDescriptor =
        CommittingSegmentDescriptor.fromSegmentCompletionReqParams(legacyParams);
    assertEquals(legacyDescriptor.getStopReason(), SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP);
    assertNull(legacyDescriptor.getExplicitStopReasonCode());

    // 1.7.0+ servers send reasonCode=120 alongside the legacy reason
    SegmentCompletionManager typedManager = mock(SegmentCompletionManager.class);
    when(typedManager.segmentCommitStart(any())).thenReturn(SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
    LLCSegmentCompletionHandlers typedHandler = new LLCSegmentCompletionHandlers();
    typedHandler._segmentCompletionManager = typedManager;

    typedHandler.segmentCommitStart(INSTANCE_ID, SEGMENT_NAME, OFFSET, 4000, 1000, 2000, 6000, 5000,
        SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP,
        SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP.getId());

    SegmentCompletionProtocol.Request.Params typedParams = captureSegmentCommitStartParams(typedManager);
    assertEquals(typedParams.getExplicitReasonCode(), SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);
    CommittingSegmentDescriptor typedDescriptor =
        CommittingSegmentDescriptor.fromSegmentCompletionReqParams(typedParams);
    assertEquals(typedDescriptor.getExplicitStopReasonCode(),
        SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);
  }

  @Test
  public void testSegmentConsumedPrefersKnownReasonCodeOverLegacyReason() {
    SegmentCompletionManager segmentCompletionManager = mock(SegmentCompletionManager.class);
    when(segmentCompletionManager.segmentConsumed(any())).thenReturn(SegmentCompletionProtocol.RESP_FAILED);
    LLCSegmentCompletionHandlers handler = new LLCSegmentCompletionHandlers();
    handler._segmentCompletionManager = segmentCompletionManager;

    handler.segmentConsumed(INSTANCE_ID, SEGMENT_NAME, OFFSET, "legacyReason", 100, 4000, 6000);

    ArgumentCaptor<SegmentCompletionProtocol.Request.Params> paramsCaptor =
        ArgumentCaptor.forClass(SegmentCompletionProtocol.Request.Params.class);
    verify(segmentCompletionManager).segmentConsumed(paramsCaptor.capture());
    SegmentCompletionProtocol.Request.Params params = paramsCaptor.getValue();
    assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_ROW_LIMIT);
    assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.ROW_LIMIT);
  }

  private static SegmentCompletionProtocol.Request.Params captureSegmentCommitStartParams(
      SegmentCompletionManager segmentCompletionManager) {
    ArgumentCaptor<SegmentCompletionProtocol.Request.Params> paramsCaptor =
        ArgumentCaptor.forClass(SegmentCompletionProtocol.Request.Params.class);
    verify(segmentCompletionManager).segmentCommitStart(paramsCaptor.capture());
    return paramsCaptor.getValue();
  }
}
