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
package org.apache.pinot.server.api;

import java.util.HashMap;
import java.util.Map;
import javax.ws.rs.core.Response;
import org.apache.pinot.common.restlet.resources.TableTierInfo;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


public class TableTierResourceTest extends BaseResourceTest {
  @Test
  public void testTableNotFound() {
    Response response = _webTarget.path("tables/unknownTable/tiers").request().get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
  }

  @Test
  public void testSegmentNotFound() {
    Response response = _webTarget.path(String.format("segments/%s/unknownSegment/tiers", OFFLINE_TABLE_NAME))
        .request()
        .get(Response.class);
    assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
  }

  @Test
  public void testTableTierInfo() {
    String requestPath = "/tables/" + REALTIME_TABLE_NAME + "/tiers";
    verifyTableTierInfo(requestPath, REALTIME_TABLE_NAME, _realtimeIndexSegments.get(0));

    requestPath = "/tables/" + OFFLINE_TABLE_NAME + "/tiers";
    verifyTableTierInfo(requestPath, OFFLINE_TABLE_NAME, _offlineIndexSegments.get(0));
  }

  @Test
  public void testTableSegmentTierInfo() {
    ImmutableSegment segment = _realtimeIndexSegments.get(0);
    String requestPath = "/segments/" + REALTIME_TABLE_NAME + "/" + segment.getSegmentName() + "/tiers";
    verifyTableTierInfo(requestPath, REALTIME_TABLE_NAME, segment);

    segment = _offlineIndexSegments.get(0);
    requestPath = "/segments/" + OFFLINE_TABLE_NAME + "/" + segment.getSegmentName() + "/tiers";
    verifyTableTierInfo(requestPath, OFFLINE_TABLE_NAME, segment);
  }

  private void verifyTableTierInfo(String requestPath, String expectedTableName, ImmutableSegment segment) {
    TableTierInfo tableTierInfo = _webTarget.path(requestPath).request().get(TableTierInfo.class);
    assertThat(tableTierInfo.getTableName()).isEqualTo(expectedTableName);
    assertThat(tableTierInfo.getSegmentTiers())
        .hasSize(1)
        .isEqualTo(nullableTierMap(segment.getSegmentName(), segment.getTier()));
  }

  private static Map<String, String> nullableTierMap(String segmentName, String tier) {
    Map<String, String> map = new HashMap<>();
    map.put(segmentName, tier);
    return map;
  }
}
