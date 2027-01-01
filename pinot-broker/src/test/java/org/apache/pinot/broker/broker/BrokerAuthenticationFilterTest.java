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
package org.apache.pinot.broker.broker;

import java.util.List;
import java.util.Map;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.container.ResourceInfo;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.UriInfo;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.api.resources.PinotBrokerHealthCheck;
import org.apache.pinot.broker.api.resources.QueryWorkloadConfigResource;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.spi.auth.BasicAuthorizationResultImpl;
import org.glassfish.grizzly.http.server.Request;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;


/// Exercises the identity and action checks on the matched Broker method using request-local test doubles.
public class BrokerAuthenticationFilterTest {
  @Test
  public void testWorkloadActionsRetainDefaultPolicy()
      throws Exception {
    AuthenticationFilter filter = new AuthenticationFilter();
    filter._resourceInfo = mock(ResourceInfo.class);
    filter._httpHeaders = mock(HttpHeaders.class);
    filter._accessControlFactory = mock(AccessControlFactory.class);
    AccessControl access = mock(AccessControl.class);
    when(filter._accessControlFactory.create()).thenReturn(access);
    when(access.authorize(any())).thenReturn(BasicAuthorizationResultImpl.success());
    Request request = mock(Request.class);
    when(request.getHeaderNames()).thenReturn(List.of());
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/queryWorkloadConfigs"));
    filter._requestProvider = () -> request;
    ContainerRequestContext context = mock(ContainerRequestContext.class);
    Map<String, String> actions = Map.of(
        "getWorkloadBudgetStats", Actions.Cluster.GET_INSTANCE_QUERY_WORKLOAD_CONFIG,
        "refreshQueryWorkloadConfig", Actions.Cluster.UPDATE_QUERY_WORKLOAD_CONFIG,
        "deleteQueryWorkloadConfig", Actions.Cluster.DELETE_QUERY_WORKLOAD_CONFIG);
    for (Map.Entry<String, String> entry : actions.entrySet()) {
      when(filter._resourceInfo.getResourceMethod())
          .thenReturn(QueryWorkloadConfigResource.class.getMethod(entry.getKey(), String.class));
      when(access.defaultAccess(filter._httpHeaders)).thenReturn(false, true);
      when(access.hasAccess(filter._httpHeaders, TargetType.CLUSTER, null, entry.getValue())).thenReturn(true);
      assertEquals(expectThrows(WebApplicationException.class, () -> filter.filter(context)).getResponse().getStatus(),
          403);
      filter.filter(context);
      when(access.hasAccess(filter._httpHeaders, TargetType.CLUSTER, null, entry.getValue())).thenReturn(false);
      assertEquals(expectThrows(WebApplicationException.class, () -> filter.filter(context)).getResponse().getStatus(),
          403);
    }
  }

  @Test
  public void testMatchedMethodControlsPublicAccess()
      throws Exception {
    AuthenticationFilter filter = new AuthenticationFilter();
    filter._resourceInfo = mock(ResourceInfo.class);
    filter._httpHeaders = mock(HttpHeaders.class);
    filter._accessControlFactory = mock(AccessControlFactory.class);
    AccessControl access = mock(AccessControl.class);
    when(filter._accessControlFactory.create()).thenReturn(access);
    Request request = mock(Request.class);
    when(request.getHeaderNames()).thenReturn(List.of());
    when(request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/test"));
    filter._requestProvider = () -> request;
    ContainerRequestContext context = mock(ContainerRequestContext.class);
    UriInfo uriInfo = mock(UriInfo.class);
    when(context.getUriInfo()).thenReturn(uriInfo);
    when(uriInfo.getPath()).thenReturn("test");

    when(filter._resourceInfo.getResourceMethod())
        .thenReturn(PinotBrokerHealthCheck.class.getMethod("getBrokerHealth"));
    filter.filter(context);
    verifyNoInteractions(access);

    when(filter._resourceInfo.getResourceMethod()).thenReturn(PinotBrokerHealthCheck.class.getMethod("getUptime"));
    when(access.hasAccess(filter._httpHeaders, TargetType.CLUSTER, null, Actions.Cluster.GET_HEALTH)).thenReturn(true);
    when(access.authorize(any())).thenReturn(new BasicAuthorizationResultImpl(false));
    assertEquals(expectThrows(WebApplicationException.class, () -> filter.filter(context)).getResponse().getStatus(),
        403);

    when(access.authorize(any())).thenReturn(BasicAuthorizationResultImpl.success());
    when(access.hasAccess(filter._httpHeaders, TargetType.CLUSTER, null, Actions.Cluster.GET_HEALTH)).thenReturn(false);
    assertEquals(expectThrows(WebApplicationException.class, () -> filter.filter(context)).getResponse().getStatus(),
        403);
    when(access.hasAccess(filter._httpHeaders, TargetType.CLUSTER, null, Actions.Cluster.GET_HEALTH)).thenReturn(true);
    filter.filter(context);
  }
}
