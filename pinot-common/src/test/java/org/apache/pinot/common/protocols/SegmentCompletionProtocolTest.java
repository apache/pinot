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

import java.net.URI;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.pinot.common.utils.URIUtils;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;


public class SegmentCompletionProtocolTest {

  @Test
  public void testRequestURL()
      throws Exception {

    // test default params
    SegmentCompletionProtocol.Request.Params params = new SegmentCompletionProtocol.Request.Params();
    SegmentCompletionProtocol.ExtendBuildTimeRequest extendBuildTimeRequest =
        new SegmentCompletionProtocol.ExtendBuildTimeRequest(params);
    URI uri = new URI(extendBuildTimeRequest.getUrl("localhost:8080", "http"));
    Assert.assertEquals(uri.getScheme(), "http");
    Assert.assertEquals(uri.getHost(), "localhost");
    Assert.assertEquals(uri.getPort(), 8080);
    Assert.assertEquals(uri.getPath(), String.format("/%s", SegmentCompletionProtocol.MSG_TYPE_EXTEND_BUILD_TIME));
    Map<String, String> paramsMap =
        Arrays.stream(uri.getQuery().split("&")).collect(Collectors.toMap(e -> e.split("=")[0], e -> e.split("=")[1]));
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_NAME), "UNKNOWN_SEGMENT");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_INSTANCE_ID), "UNKNOWN_INSTANCE");
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON_CODE));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_BUILD_TIME_MILLIS));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_WAIT_TIME_MILLIS));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_EXTRA_TIME_SEC));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_MEMORY_USED_BYTES));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_SIZE_BYTES));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_ROW_COUNT));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_LOCATION));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_STREAM_PARTITION_MSG_OFFSET));

    // test that params set only if valid values
    params = new SegmentCompletionProtocol.Request.Params().withSegmentName("foo__0__0__12345Z")
        .withInstanceId("Server_localhost_8099").withReason(null).withBuildTimeMillis(-100).withWaitTimeMillis(0)
        .withExtraTimeSec(-1).withMemoryUsedBytes(0).withSegmentSizeBytes(-12345).withNumRows(0)
        .withSegmentLocation(null).withStreamPartitionMsgOffset(null);
    SegmentCompletionProtocol.SegmentConsumedRequest segmentConsumedRequest =
        new SegmentCompletionProtocol.SegmentConsumedRequest(params);
    uri = new URI(segmentConsumedRequest.getUrl("localhost:8080", "http"));
    paramsMap =
        Arrays.stream(uri.getQuery().split("&")).collect(Collectors.toMap(e -> e.split("=")[0], e -> e.split("=")[1]));
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_NAME), "foo__0__0__12345Z");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_INSTANCE_ID), "Server_localhost_8099");
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON_CODE));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_BUILD_TIME_MILLIS));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_WAIT_TIME_MILLIS));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_EXTRA_TIME_SEC));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_MEMORY_USED_BYTES));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_SIZE_BYTES));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_ROW_COUNT));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_LOCATION));
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_STREAM_PARTITION_MSG_OFFSET));

    params = new SegmentCompletionProtocol.Request.Params().withSegmentName("foo__0__0__12345Z")
        .withInstanceId("Server_localhost_8099").withReason(SegmentCompletionProtocol.REASON_ROW_LIMIT)
        .withBuildTimeMillis(1000)
        .withWaitTimeMillis(2000).withExtraTimeSec(3000).withMemoryUsedBytes(4000).withSegmentSizeBytes(5000)
        .withNumRows(6000).withSegmentLocation("/tmp/segment").withStreamPartitionMsgOffset("7000");
    SegmentCompletionProtocol.SegmentCommitStartRequest commitStartRequestWithAllParams =
        new SegmentCompletionProtocol.SegmentCommitStartRequest(params);
    uri = new URI(commitStartRequestWithAllParams.getUrl("localhost:8080", "http"));
    paramsMap =
        Arrays.stream(uri.getQuery().split("&")).collect(Collectors.toMap(e -> e.split("=")[0], e -> e.split("=")[1]));
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_NAME), "foo__0__0__12345Z");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_INSTANCE_ID), "Server_localhost_8099");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON),
        SegmentCompletionProtocol.REASON_ROW_LIMIT);
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON_CODE), "100");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_BUILD_TIME_MILLIS), "1000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_WAIT_TIME_MILLIS), "2000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_EXTRA_TIME_SEC), "3000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_MEMORY_USED_BYTES), "4000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_SIZE_BYTES), "5000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_ROW_COUNT), "6000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_LOCATION), "/tmp/segment");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_STREAM_PARTITION_MSG_OFFSET), "7000");

    // test param encoding
    params = new SegmentCompletionProtocol.Request.Params().withSegmentName("foo%%__0__0__12345Z")
        .withInstanceId("Server_localhost_8099").withReason("{\"type\":\"ROW_LIMIT\", \"value\":1000}")
        .withBuildTimeMillis(1000).withWaitTimeMillis(2000).withExtraTimeSec(3000).withMemoryUsedBytes(4000)
        .withSegmentSizeBytes(5000).withNumRows(6000).withSegmentLocation("s3://my.bucket/segment")
        .withStreamPartitionMsgOffset(
            "{\"shardId-000000000001\":\"49615238429973311938200772279310862572716999467690098706\"}");
    SegmentCompletionProtocol.SegmentCommitStartRequest segmentCommitStartRequest =
        new SegmentCompletionProtocol.SegmentCommitStartRequest(params);
    String url = segmentCommitStartRequest.getUrl("localhost:8080", "http");
    Assert.assertEquals(url,
    // CHECKSTYLE:OFF
        "http://localhost:8080/segmentCommitStart?extraTimeSec=3000&segmentSizeBytes=5000&reason=%7B%22type%22%3A%22ROW_LIMIT%22%2C%20%22value%22%3A1000%7D&buildTimeMillis=1000&streamPartitionMsgOffset=%7B%22shardId-000000000001%22%3A%2249615238429973311938200772279310862572716999467690098706%22%7D&instance=Server_localhost_8099&waitTimeMillis=2000&name=foo%25%25__0__0__12345Z&location=s3%3A%2F%2Fmy.bucket%2Fsegment&rowCount=6000&memoryUsedBytes=4000");
    // CHECKSTYLE:ON

    paramsMap = Arrays.stream(url.split("\\?")[1].split("&"))
        .collect(Collectors.toMap(e -> e.split("=")[0], e -> e.split("=")[1]));
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_NAME),
        URIUtils.encode("foo%%__0__0__12345Z"));
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_INSTANCE_ID),
        URIUtils.encode("Server_localhost_8099"));
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON),
        "%7B%22type%22%3A%22ROW_LIMIT%22%2C%20%22value%22%3A1000%7D");
    Assert.assertNull(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON_CODE));
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_BUILD_TIME_MILLIS), "1000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_WAIT_TIME_MILLIS), "2000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_EXTRA_TIME_SEC), "3000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_MEMORY_USED_BYTES), "4000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_SIZE_BYTES), "5000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_ROW_COUNT), "6000");
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_SEGMENT_LOCATION),
        URIUtils.encode("s3://my.bucket/segment"));
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_STREAM_PARTITION_MSG_OFFSET),
        URIUtils.encode("{\"shardId-000000000001\":\"49615238429973311938200772279310862572716999467690098706\"}"));
  }

  @Test
  public void testReasonCodeCompatibilityAndPrecedence() {
    SegmentCompletionProtocol.Request.Params params =
        new SegmentCompletionProtocol.Request.Params().withReasonCode(SegmentCompletionProtocol.ReasonCode.TIME_LIMIT);
    Assert.assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_TIME_LIMIT);
    Assert.assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.TIME_LIMIT);

    params = new SegmentCompletionProtocol.Request.Params().withReason("customReason")
        .withReasonCode(SegmentCompletionProtocol.ReasonCode.ROW_LIMIT);
    Assert.assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_ROW_LIMIT);
    Assert.assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.ROW_LIMIT);

    params = new SegmentCompletionProtocol.Request.Params()
        .withReasonCodeParam(110);
    Assert.assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_TIME_LIMIT);
    Assert.assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.TIME_LIMIT);

    params = new SegmentCompletionProtocol.Request.Params().withReason(SegmentCompletionProtocol.REASON_ROW_LIMIT)
        .withReasonCodeParam(999);
    Assert.assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_ROW_LIMIT);
    Assert.assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.ROW_LIMIT);

    params = new SegmentCompletionProtocol.Request.Params().withReasonCodeParam(999);
    Assert.assertNull(params.getReason());
    Assert.assertNull(params.getReasonCode());
  }

  @Test
  public void testExplicitReasonCodeDistinguishesWireCodeFromLegacyFallback() {
    SegmentCompletionProtocol.Request.Params params = new SegmentCompletionProtocol.Request.Params();
    assertNull(params.getReason());
    assertNull(params.getReasonCode());
    assertNull(params.getExplicitReasonCode());

    // Legacy reason-only request: fallback getReasonCode() resolves, but getExplicitReasonCode() stays null
    params = new SegmentCompletionProtocol.Request.Params()
        .withReason(SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP)
        .withReasonCodeParam(null);
    assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP);
    assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);
    assertNull(params.getExplicitReasonCode());

    // Unknown wire code falls back to legacy reason without marking an explicit code
    params = new SegmentCompletionProtocol.Request.Params()
        .withReason(SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP)
        .withReasonCodeParam(999);
    assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP);
    assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);
    assertNull(params.getExplicitReasonCode());

    // Explicit wire reasonCode=120 populates both getReasonCode() and getExplicitReasonCode()
    params = new SegmentCompletionProtocol.Request.Params()
        .withReason(SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP)
        .withReasonCodeParam(120);
    assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP);
    assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);
    assertEquals(params.getExplicitReasonCode(), SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);

    // Copy constructor preserves the explicit code
    SegmentCompletionProtocol.Request.Params copied = new SegmentCompletionProtocol.Request.Params(params);
    assertEquals(copied.getExplicitReasonCode(), SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);

    // Explicit wire code overrides conflicting legacy reason
    params = new SegmentCompletionProtocol.Request.Params()
        .withReason(SegmentCompletionProtocol.REASON_TIME_LIMIT)
        .withReasonCodeParam(120);
    assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP);
    assertEquals(params.getExplicitReasonCode(), SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);

    params = new SegmentCompletionProtocol.Request.Params()
        .withReason(SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP)
        .withReasonCodeParam(110);
    assertEquals(params.getReason(), SegmentCompletionProtocol.REASON_TIME_LIMIT);
    assertEquals(params.getExplicitReasonCode(), SegmentCompletionProtocol.ReasonCode.TIME_LIMIT);

    // Clearing the typed code or replacing it with a legacy reason clears the explicit code
    params.withReasonCode(null);
    assertNull(params.getReasonCode());
    assertNull(params.getExplicitReasonCode());

    params = new SegmentCompletionProtocol.Request.Params()
        .withReasonCode(SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP)
        .withReason(SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP);
    assertEquals(params.getReasonCode(), SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP);
    assertNull(params.getExplicitReasonCode());
  }

  @Test
  public void testReasonCodeValuesAreStableAndUnique() {
    Object[][] expectedValues = {
        {SegmentCompletionProtocol.ReasonCode.ROW_LIMIT, 100, SegmentCompletionProtocol.REASON_ROW_LIMIT},
        {SegmentCompletionProtocol.ReasonCode.TIME_LIMIT, 110, SegmentCompletionProtocol.REASON_TIME_LIMIT},
        {SegmentCompletionProtocol.ReasonCode.END_OF_PARTITION_GROUP, 120,
            SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP},
        {SegmentCompletionProtocol.ReasonCode.FORCE_COMMIT_MESSAGE_RECEIVED, 130,
            SegmentCompletionProtocol.REASON_FORCE_COMMIT_MESSAGE_RECEIVED},
        {SegmentCompletionProtocol.ReasonCode.INDEX_CAPACITY_THRESHOLD_BREACHED, 140,
            SegmentCompletionProtocol.REASON_INDEX_CAPACITY_THRESHOLD_BREACHED}
    };

    Set<Integer> ids = new HashSet<>();
    for (Object[] expectedValue : expectedValues) {
      SegmentCompletionProtocol.ReasonCode reasonCode =
          (SegmentCompletionProtocol.ReasonCode) expectedValue[0];
      int id = (int) expectedValue[1];
      String reason = (String) expectedValue[2];

      Assert.assertTrue(ids.add(id), "Reason code IDs must be unique");
      Assert.assertEquals(reasonCode.getId(), id);
      Assert.assertEquals(reasonCode.getReason(), reason);
      Assert.assertEquals(SegmentCompletionProtocol.ReasonCode.fromCode(id), reasonCode);
      Assert.assertEquals(SegmentCompletionProtocol.ReasonCode.fromReason(reason), reasonCode);
    }

    Assert.assertEquals(ids.size(), SegmentCompletionProtocol.ReasonCode.values().length);
  }

  @Test
  public void testReasonCodeRequestRetainsLegacyReasonForOldController()
      throws Exception {
    SegmentCompletionProtocol.Request.Params params = new SegmentCompletionProtocol.Request.Params()
        .withSegmentName("foo__0__0__12345Z")
        .withInstanceId("Server_localhost_8099")
        .withStreamPartitionMsgOffset("7000")
        .withReasonCode(SegmentCompletionProtocol.ReasonCode.ROW_LIMIT);
    SegmentCompletionProtocol.SegmentConsumedRequest request =
        new SegmentCompletionProtocol.SegmentConsumedRequest(params);

    URI uri = new URI(request.getUrl("localhost:8080", "http"));
    Map<String, String> paramsMap =
        Arrays.stream(uri.getQuery().split("&")).collect(Collectors.toMap(e -> e.split("=")[0], e -> e.split("=")[1]));

    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON),
        SegmentCompletionProtocol.REASON_ROW_LIMIT);
    Assert.assertEquals(paramsMap.get(SegmentCompletionProtocol.PARAM_REASON_CODE), "100");
  }

  @Test
  public void testSegmentCommitEndWithMetadataRequestMetadataTarLocation()
      throws Exception {
    SegmentCompletionProtocol.Request.Params params =
        new SegmentCompletionProtocol.Request.Params().withSegmentName("seg").withInstanceId("Server_1");
    String urlWithoutParam =
        new SegmentCompletionProtocol.SegmentCommitEndWithMetadataRequest(params).getUrl("localhost:8080", "http");
    Assert.assertFalse(urlWithoutParam.contains(SegmentCompletionProtocol.PARAM_METADATA_TAR_LOCATION));

    String location = "hdfs://root/table/seg.metadata.tar.gz.tmp.123";
    params.withMetadataTarLocation(location);
    Assert.assertEquals(params.getMetadataTarLocation(), location);
    Assert.assertEquals(new SegmentCompletionProtocol.Request.Params(params).getMetadataTarLocation(), location);
    URI uri = new URI(
        new SegmentCompletionProtocol.SegmentCommitEndWithMetadataRequest(params).getUrl("localhost:8080", "http"));
    Assert.assertTrue(uri.getQuery().contains(SegmentCompletionProtocol.PARAM_METADATA_TAR_LOCATION + "=" + location),
        uri.getQuery());
  }
}
