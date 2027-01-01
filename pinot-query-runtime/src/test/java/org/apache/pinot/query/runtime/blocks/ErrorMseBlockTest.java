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
package org.apache.pinot.query.runtime.blocks;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.JsonUtils;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;


public class ErrorMseBlockTest {

  @Test
  public void toStringIncludesProvenance()
      throws Exception {
    ErrorMseBlock block =
        new ErrorMseBlock(3, 7, "Server_localhost_8000", Map.of(QueryErrorCode.INTERNAL, "boom"));

    JsonNode json = JsonUtils.stringToJsonNode(block.toString());

    assertThat(json.get("type").asText()).isEqualTo("error");
    // stage/worker/server are surfaced so downstream logs can locate where the failure originated.
    assertThat(json.get("stageId").asInt()).isEqualTo(3);
    assertThat(json.get("workerId").asInt()).isEqualTo(7);
    assertThat(json.get("serverId").asText()).isEqualTo("Server_localhost_8000");
    assertThat(json.get("errorMessages").toString()).contains("boom");
  }

  @Test
  public void toStringHandlesUnknownProvenance()
      throws Exception {
    // The deprecated constructor leaves the origin undetermined: stageId/workerId = -1, serverId = null.
    @SuppressWarnings("deprecation")
    ErrorMseBlock block = new ErrorMseBlock(Map.of(QueryErrorCode.UNKNOWN, "no context"));

    JsonNode json = JsonUtils.stringToJsonNode(block.toString());

    assertThat(json.get("stageId").asInt()).isEqualTo(-1);
    assertThat(json.get("workerId").asInt()).isEqualTo(-1);
    assertThat(json.get("serverId").isNull())
        .as("serverId should serialize as null when the origin is unknown")
        .isTrue();
  }
}
