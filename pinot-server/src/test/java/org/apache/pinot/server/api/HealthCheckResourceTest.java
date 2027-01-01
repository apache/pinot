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

import javax.ws.rs.core.Response;
import org.apache.pinot.common.utils.ServiceStatus;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


public class HealthCheckResourceTest extends BaseResourceTest {

  @Test
  public void checkHealthProbes() {
    ServiceStatus.ServiceStatusCallback mockSuccessCallback = mock(ServiceStatus.ServiceStatusCallback.class);
    ServiceStatus.ServiceStatusCallback mockFailureCallback = mock(ServiceStatus.ServiceStatusCallback.class);
    when(mockSuccessCallback.getServiceStatus()).thenReturn(ServiceStatus.Status.GOOD);
    when(mockFailureCallback.getServiceStatus()).thenReturn(ServiceStatus.Status.BAD);

    assertLivenessOkAndReadiness(503);

    ServiceStatus.setServiceStatusCallback(_instanceId, mockSuccessCallback);
    assertLivenessOkAndReadiness(200);

    ServiceStatus.setServiceStatusCallback(_instanceId, mockFailureCallback);
    assertLivenessOkAndReadiness(503);

    // Start shutting down the HTTP server, only liveness check should go through
    ServiceStatus.setServiceStatusCallback(_instanceId, mockSuccessCallback);
    _adminApiApplication.startShuttingDown();
    assertLivenessOkAndReadiness(503);
  }

  private void assertLivenessOkAndReadiness(int expectedReadinessStatus) {
    assertThat(_webTarget.path("/health/liveness").request().get(Response.class).getStatus()).isEqualTo(200);
    assertThat(_webTarget.path("/health").queryParam("checkType", "liveness").request().get(Response.class).getStatus())
        .isEqualTo(200);
    assertThat(_webTarget.path("/health").request().get(Response.class).getStatus()).isEqualTo(expectedReadinessStatus);
    assertThat(_webTarget.path("/health/readiness").request().get(Response.class).getStatus())
        .isEqualTo(expectedReadinessStatus);
    assertThat(
        _webTarget.path("/health").queryParam("checkType", "readiness").request().get(Response.class).getStatus())
        .isEqualTo(expectedReadinessStatus);
  }
}
