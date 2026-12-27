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
package org.apache.pinot.broker.api.resources;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import javax.annotation.Nullable;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.helix.AccessOption;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.broker.AccessControlFactory;
import org.apache.pinot.broker.broker.BasicAuthAccessControlFactory;
import org.apache.pinot.broker.broker.ZkBasicAuthAccessControlFactory;
import org.apache.pinot.broker.routing.manager.BrokerRoutingManager;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.utils.BcryptUtils;
import org.apache.pinot.common.utils.config.AccessControlUserConfigUtils;
import org.apache.pinot.core.routing.RoutingTable;
import org.apache.pinot.core.routing.SegmentsToQuery;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.spi.config.user.ComponentType;
import org.apache.pinot.spi.config.user.RoleType;
import org.apache.pinot.spi.config.user.UserConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.glassfish.grizzly.http.server.Request;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class PinotBrokerDebugTest {
  private static final String ROUTING_USER = "reader";
  private static final String ROUTING_PASSWORD = "test-password";

  @DataProvider
  public Object[][] routingAccessControls()
      throws Exception {
    BasicAuthAccessControlFactory configuredAuth = new BasicAuthAccessControlFactory();
    configuredAuth.init(new PinotConfiguration(Map.of("principals", ROUTING_USER, "principals.reader.password",
        ROUTING_PASSWORD, "principals.reader.tables", "orders,billing", "principals.reader.excludeTables",
        "billing_OFFLINE")));

    UserConfig user = new UserConfig(ROUTING_USER, BcryptUtils.encrypt(ROUTING_PASSWORD), ComponentType.BROKER.name(),
        RoleType.USER.name(), List.of("orders", "billing"), List.of("billing_OFFLINE"), null);
    String userConfigPath = "/CONFIGS/USER";
    String userConfigName = user.getUsernameWithComponent();
    @SuppressWarnings("unchecked")
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    when(propertyStore.getChildNames(userConfigPath, AccessOption.PERSISTENT)).thenReturn(List.of(userConfigName));
    when(propertyStore.get(List.of(userConfigPath + "/" + userConfigName), null, AccessOption.PERSISTENT, false))
        .thenReturn(List.of(AccessControlUserConfigUtils.toZNRecord(user)));
    ZkBasicAuthAccessControlFactory zkAuth = new ZkBasicAuthAccessControlFactory();
    zkAuth.init(new PinotConfiguration(), propertyStore);

    return new Object[][]{{configuredAuth, false}, {configuredAuth, true}, {zkAuth, false}, {zkAuth, true}};
  }

  @Test(dataProvider = "routingAccessControls")
  public void testSqlRoutingRequiresTableAccess(AccessControlFactory accessControlFactory, boolean includeOptional)
      throws Exception {
    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    ServerInstance server = mock(ServerInstance.class);
    SegmentsToQuery segments = new SegmentsToQuery(List.of("active"), List.of("optional"));
    when(routingManager.getRoutingTable(any(BrokerRequest.class), anyLong()))
        .thenReturn(new RoutingTable(Map.of(server, segments), List.of(), 0));

    PinotBrokerDebug brokerDebug = new PinotBrokerDebug();
    brokerDebug._accessControlFactory = accessControlFactory;
    FieldUtils.writeField(brokerDebug, "_routingManager", routingManager, true);
    HttpHeaders headers = mock(HttpHeaders.class);
    BiFunction<String, Request, Map<?, ?>> getRoutingTable = includeOptional
        ? (sql, request) -> brokerDebug.getRoutingTableForQueryWithOptionalSegments(sql, headers, request)
        : (sql, request) -> brokerDebug.getRoutingTableForQuery(sql, headers, request);
    String sql = "SELECT * FROM orders_OFFLINE";
    Request authorized = routingRequest(ROUTING_PASSWORD);

    assertRoutingStatus(getRoutingTable, sql, routingRequest(null), Response.Status.UNAUTHORIZED);
    assertRoutingStatus(getRoutingTable, sql, routingRequest("wrong-password"), Response.Status.UNAUTHORIZED);
    assertRoutingStatus(getRoutingTable, "SELECT * FROM internal_OFFLINE", authorized, Response.Status.FORBIDDEN);
    assertRoutingStatus(getRoutingTable, "SELECT * FROM billing_OFFLINE", authorized, Response.Status.FORBIDDEN);
    verifyNoInteractions(routingManager);

    Object expected = includeOptional ? segments : segments.getSegments();
    assertEquals(getRoutingTable.apply(sql, authorized).get(server), expected);
  }

  private static void assertRoutingStatus(BiFunction<String, Request, Map<?, ?>> getRoutingTable, String sql,
      Request request, Response.Status status) {
    WebApplicationException exception = expectThrows(WebApplicationException.class,
        () -> getRoutingTable.apply(sql, request));
    assertEquals(exception.getResponse().getStatus(), status.getStatusCode());
  }

  private static Request routingRequest(@Nullable String password) {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());
    if (password == null) {
      when(request.getHeaderNames()).thenReturn(List.of());
    } else {
      String headerName = AccessControlFactory.HEADER_AUTHORIZATION;
      when(request.getHeaderNames()).thenReturn(List.of(headerName));
      when(request.getHeaders(headerName)).thenReturn(List.of(BasicAuthTokenUtils.toBasicAuthToken(ROUTING_USER,
          password)));
    }
    return request;
  }

  @Test
  public void testGetRoutingTableUsesSameRequestIdForOfflineAndRealtime()
      throws Exception {
    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.getRoutingTable(any(BrokerRequest.class), anyLong()))
        .thenReturn(new RoutingTable(Map.of(), List.of(), 0));

    PinotBrokerDebug brokerDebug = new PinotBrokerDebug();
    Field routingManagerField = PinotBrokerDebug.class.getDeclaredField("_routingManager");
    routingManagerField.setAccessible(true);
    routingManagerField.set(brokerDebug, routingManager);

    brokerDebug.getRoutingTable("testTable", (HttpHeaders) null);

    ArgumentCaptor<Long> requestIdCaptor = ArgumentCaptor.forClass(Long.class);
    verify(routingManager, times(2)).getRoutingTable(any(BrokerRequest.class), requestIdCaptor.capture());
    List<Long> requestIds = requestIdCaptor.getAllValues();
    assertEquals(requestIds.size(), 2);
    assertEquals(requestIds.get(0), requestIds.get(1));
  }

  @Test
  public void testGetRoutingTableForRealtimeOnlyRawTableDoesNotSkewRequestId()
      throws Exception {
    BrokerRoutingManager routingManager = mock(BrokerRoutingManager.class);
    when(routingManager.getRoutingTable(any(BrokerRequest.class), anyLong())).thenAnswer(invocation -> {
      BrokerRequest brokerRequest = invocation.getArgument(0);
      String tableNameWithType = brokerRequest.getQuerySource().getTableName();
      if (tableNameWithType.endsWith("_REALTIME")) {
        return new RoutingTable(Map.of(), List.of(), 0);
      }
      return null;
    });

    PinotBrokerDebug brokerDebug = new PinotBrokerDebug();
    Field routingManagerField = PinotBrokerDebug.class.getDeclaredField("_routingManager");
    routingManagerField.setAccessible(true);
    routingManagerField.set(brokerDebug, routingManager);

    brokerDebug.getRoutingTable("testTable", (HttpHeaders) null);
    brokerDebug.getRoutingTable("testTable", (HttpHeaders) null);

    ArgumentCaptor<BrokerRequest> brokerRequestCaptor = ArgumentCaptor.forClass(BrokerRequest.class);
    ArgumentCaptor<Long> requestIdCaptor = ArgumentCaptor.forClass(Long.class);
    verify(routingManager, times(4)).getRoutingTable(brokerRequestCaptor.capture(), requestIdCaptor.capture());
    List<BrokerRequest> brokerRequests = brokerRequestCaptor.getAllValues();
    List<Long> requestIds = requestIdCaptor.getAllValues();

    assertEquals(brokerRequests.size(), 4);
    assertEquals(requestIds.size(), 4);

    Long firstRealtimeRequestId = null;
    Long secondRealtimeRequestId = null;
    for (int i = 0; i < brokerRequests.size(); i++) {
      if (brokerRequests.get(i).getQuerySource().getTableName().endsWith("_REALTIME")) {
        if (firstRealtimeRequestId == null) {
          firstRealtimeRequestId = requestIds.get(i);
        } else {
          secondRealtimeRequestId = requestIds.get(i);
        }
      }
    }

    assertTrue(firstRealtimeRequestId != null);
    assertTrue(secondRealtimeRequestId != null);
    assertEquals((long) secondRealtimeRequestId, firstRealtimeRequestId + 1);
  }
}
