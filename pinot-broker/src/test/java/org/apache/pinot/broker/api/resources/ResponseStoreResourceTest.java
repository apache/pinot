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

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.broker.AccessControlFactory;
import org.apache.pinot.broker.broker.BasicAuthAccessControlFactory;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.cursors.AbstractResponseStore;
import org.apache.pinot.common.response.broker.CursorResponseNative;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.auth.BasicAuthorizationResultImpl;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.auth.TableRowColAccessResultImpl;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.JsonUtils;
import org.glassfish.grizzly.http.server.Request;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.Spy;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.longThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


public class ResponseStoreResourceTest {

  private AutoCloseable _mocks;

  @Mock
  private AbstractResponseStore _responseStore;

  @Mock
  private HttpHeaders _httpHeaders;

  @Mock
  private Request _request;

  @Mock
  private AccessControlFactory _accessControlFactory;

  @Mock
  private AccessControl _accessControl;

  @Mock
  private AsyncResponse _asyncResponse;

  @Spy
  private PinotConfiguration _brokerConf = new PinotConfiguration();

  @InjectMocks
  private ResponseStoreResource _resource;

  @BeforeMethod
  public void setUp() {
    _mocks = MockitoAnnotations.openMocks(this);
  }

  @AfterMethod(alwaysRun = true)
  public void tearDown()
      throws Exception {
    _mocks.close();
  }

  @Test
  public void testDeleteExpiredResponsesSuccess()
      throws Exception {
    long cutoff = 1000000L;
    when(_responseStore.deleteExpiredResponses(cutoff)).thenReturn(3);

    String result = _resource.deleteExpiredResponses(cutoff, _httpHeaders);

    assertEquals(result, "Deleted 3 expired response(s).");
  }

  @Test
  public void testDeleteExpiredResponsesReturnsZeroCount()
      throws Exception {
    long cutoff = 1000000L;
    when(_responseStore.deleteExpiredResponses(cutoff)).thenReturn(0);

    String result = _resource.deleteExpiredResponses(cutoff, _httpHeaders);

    assertEquals(result, "Deleted 0 expired response(s).");
  }

  @Test
  public void testDeleteExpiredResponsesReturns500OnException()
      throws Exception {
    long cutoff = 1000000L;
    when(_responseStore.deleteExpiredResponses(cutoff)).thenThrow(new RuntimeException("FS failure"));

    try {
      _resource.deleteExpiredResponses(cutoff, _httpHeaders);
      fail("Expected WebApplicationException on store failure");
    } catch (WebApplicationException e) {
      assertEquals(e.getResponse().getStatus(), 500);
    }
  }

  @Test
  public void testDeleteExpiredResponsesDefaultsToCurrentTimeWhenParamMissing()
      throws Exception {
    when(_responseStore.deleteExpiredResponses(anyLong())).thenReturn(0);
    String result = _resource.deleteExpiredResponses(null, _httpHeaders);
    assertEquals(result, "Deleted 0 expired response(s).");
    // Verify deleteExpiredResponses was called with a timestamp close to now
    verify(_responseStore).deleteExpiredResponses(longThat(ts -> Math.abs(ts - System.currentTimeMillis()) < 5000));
  }

  @DataProvider
  public Object[][] deniedQueryTables() {
    return new Object[][]{{"analytics.events"}, {"analytics.categories_OFFLINE"}};
  }

  @Test(dataProvider = "deniedQueryTables")
  public void testCursorRequiresQueryActionOnEveryTable(String deniedTable)
      throws Exception {
    Set<String> tables = Set.of("analytics.events", "analytics.categories_OFFLINE");
    CursorResponseNative response = mockStoredCursor();
    response.setAuthorizedQueryTables(tables);
    response.setAuthorizedLookupTables(Set.of());
    when(_accessControl.authorize(any(), eq(tables))).thenReturn(TableAuthorizationResult.success());
    for (String table : tables) {
      when(_accessControl.hasAccess(_httpHeaders, TargetType.TABLE, table, Actions.Table.QUERY)).thenReturn(true);
      when(_accessControl.authorize(_httpHeaders, TargetType.TABLE, table, Actions.Table.QUERY)).thenCallRealMethod();
    }
    when(_accessControl.hasAccess(_httpHeaders, TargetType.TABLE, deniedTable, Actions.Table.QUERY)).thenReturn(false);
    assertCursorReadDenied();

    when(_accessControl.hasAccess(_httpHeaders, TargetType.TABLE, deniedTable, Actions.Table.QUERY)).thenReturn(true);
    assertSame(_resource.getSqlQueryMetadata("cursor", _request, _httpHeaders), response);
    when(_responseStore.handleCursorRequest("cursor", 0, 10)).thenReturn(response);
    _resource.getSqlQueryResult("cursor", 0, 10, _request, _httpHeaders, _asyncResponse);
    ArgumentCaptor<Response> page = ArgumentCaptor.forClass(Response.class);
    verify(_asyncResponse).resume(page.capture());
    assertEquals(page.getValue().getStatus(), Response.Status.OK.getStatusCode());
  }

  @Test
  public void testCursorRequiresStoredLookupPermissions()
      throws Exception {
    CursorResponseNative response = mockStoredCursor();
    Set<String> lookupTables = Set.of("analytics.categories_OFFLINE");
    response.setAuthorizedLookupTables(lookupTables);
    when(_accessControl.hasAccess(_httpHeaders, TargetType.TABLE, "analytics.categories_OFFLINE", Actions.Table.QUERY))
        .thenReturn(true);
    when(_accessControl.authorizeLookupTables(any(), eq(lookupTables)))
        .thenReturn(new TableAuthorizationResult(lookupTables));

    assertCursorReadDenied();

    when(_accessControl.authorizeLookupTables(any(), eq(lookupTables))).thenReturn(TableAuthorizationResult.success());
    assertSame(_resource.getSqlQueryMetadata("cursor", _request, _httpHeaders), response);
    assertFalse(JsonUtils.objectToJsonNode(response).has("authorizedLookupTables"));
    assertFalse(JsonUtils.objectToJsonNode(response).has("authorizedQueryTables"));
    assertFalse(JsonUtils.objectToJsonNode(response).has("authorizedLogicalTables"));
    assertFalse(JsonUtils.objectToJsonNode(response).has("authorizedPhysicalTables"));
  }

  @Test
  public void testCursorRequiresOriginalPhysicalSources()
      throws Exception {
    CursorResponseNative response = mockStoredCursor();
    response.setAuthorizedLookupTables(Set.of());
    Set<String> sources = Set.of("analytics.archive_OFFLINE", "analytics.current_REALTIME");
    response.setAuthorizedPhysicalTables(sources);
    when(_accessControl.authorizePhysicalTables(any(), eq(sources))).thenReturn(new TableAuthorizationResult(sources));
    assertCursorReadDenied();
  }

  @Test
  public void testCursorRechecksPhysicalSourceFilters()
      throws Exception {
    CursorResponseNative response = mockStoredCursor();
    response.setAuthorizedLookupTables(Set.of());
    String source = "analytics.archive_OFFLINE";
    response.setAuthorizedLogicalTables(Set.of("analytics.events"));
    response.setAuthorizedPhysicalTables(Set.of(source));
    when(_accessControl.authorizePhysicalTables(any(), eq(Set.of(source))))
        .thenReturn(TableAuthorizationResult.success());
    when(_accessControl.authorize(_httpHeaders, TargetType.TABLE, source, Actions.Table.QUERY))
        .thenReturn(BasicAuthorizationResultImpl.success());
    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH,
        CommonConstants.Broker.DEFAULT_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH)).thenReturn(true);
    when(_accessControl.getRowFiltersForLogicalScan(any(), eq("analytics.events")))
        .thenReturn(Optional.of(List.of()));
    assertSame(_resource.getSqlQueryMetadata("cursor", _request, _httpHeaders), response);
    when(_accessControl.hasPhysicalTableRowFilters(any(), eq(source))).thenReturn(true);
    assertCursorReadDenied();
  }

  @Test
  public void testCursorRejectsUnreadableLogicalTablePolicy()
      throws Exception {
    CursorResponseNative response = mockStoredCursor();
    Set<String> tables = Set.of("logicalOrders");
    response.setTablesQueried(tables);
    response.setAuthorizedQueryTables(tables);
    response.setAuthorizedLogicalTables(tables);
    response.setAuthorizedPhysicalTables(Set.of("orders_OFFLINE"));
    response.setAuthorizedLookupTables(Set.of());

    BasicAuthAccessControlFactory factory = new BasicAuthAccessControlFactory();
    factory.init(new PinotConfiguration(Map.of("principals", "admin", "principals.admin.password", "test",
        "principals.admin.logicalOrders.rls", "visible = true")));
    when(_accessControlFactory.create()).thenReturn(factory.create());
    when(_request.getHeaderNames()).thenReturn(List.of("authorization"));
    when(_request.getHeaders("authorization"))
        .thenReturn(List.of(BasicAuthTokenUtils.toBasicAuthToken("admin", "test")));
    assertSame(_resource.getSqlQueryMetadata("cursor", _request, _httpHeaders), response);

    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH,
        CommonConstants.Broker.DEFAULT_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH)).thenReturn(true);
    assertCursorReadDenied();
  }

  @Test
  public void testCursorRequiresStoredSubqueryPermissions()
      throws Exception {
    CursorResponseNative response = new CursorResponseNative();
    Set<String> tables = Set.of("events", "categories");
    response.setTablesQueried(tables);
    response.setAuthorizedQueryTables(tables);
    response.setAuthorizedLogicalTables(Set.of());
    response.setAuthorizedPhysicalTables(Set.of());
    response.setAuthorizedLookupTables(Set.of());
    when(_responseStore.exists("cursor")).thenReturn(true);
    when(_responseStore.readResponse("cursor")).thenReturn(response);
    when(_request.getHeaderNames()).thenReturn(List.of());
    when(_request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/responseStore/cursor"));
    when(_accessControlFactory.create()).thenReturn(_accessControl);
    when(_accessControl.authorize(any(), eq(tables)))
        .thenReturn(new TableAuthorizationResult(Set.of("categories")));
    for (String table : tables) {
      when(_accessControl.hasAccess(_httpHeaders, TargetType.TABLE, table, Actions.Table.QUERY)).thenReturn(true);
      when(_accessControl.authorize(_httpHeaders, TargetType.TABLE, table, Actions.Table.QUERY)).thenCallRealMethod();
    }

    assertCursorReadDenied();
  }

  @Test
  public void testRejectsCursorWithoutVerifiedLookupScope()
      throws Exception {
    mockStoredCursor();
    assertCursorReadDenied();
  }

  @Test
  public void testRejectsCursorWithoutResolvedQueryScope()
      throws Exception {
    CursorResponseNative response = mockStoredCursor();
    response.setAuthorizedLookupTables(Set.of());
    response.setAuthorizedQueryTables(null);
    assertCursorReadDenied();
  }

  @Test
  public void testRejectsCursorWithoutLogicalTableScope()
      throws Exception {
    CursorResponseNative response = mockStoredCursor();
    response.setAuthorizedLookupTables(Set.of());
    response.setAuthorizedLogicalTables(null);
    assertCursorReadDenied();
  }

  @Test
  public void testCursorUsesResolvedTableForQueryAction()
      throws Exception {
    CursorResponseNative response = mockStoredCursor();
    response.setAuthorizedLookupTables(Set.of());
    response.setAuthorizedQueryTables(Set.of("analytics.events_OFFLINE"));
    // This provider only overrides authorize for actions. The default hasAccess allows every action.
    when(_accessControlFactory.create()).thenReturn(new AccessControl() {
      @Override
      public TableAuthorizationResult authorize(RequesterIdentity requester, Set<String> tables) {
        assertEquals(tables, Set.of("analytics.events_OFFLINE"));
        return TableAuthorizationResult.success();
      }

      @Override
      public AuthorizationResult authorize(HttpHeaders headers, TargetType type, String table, String action) {
        assertEquals(type, TargetType.TABLE);
        assertEquals(action, Actions.Table.QUERY);
        return new BasicAuthorizationResultImpl(table.equals("analytics.events"));
      }
    });
    assertCursorReadDenied();
  }

  @Test
  public void testCursorRespectsRowFilterSetting()
      throws Exception {
    CursorResponseNative response = mockStoredCursor();
    response.setAuthorizedLookupTables(Set.of());
    assertSame(_resource.getSqlQueryMetadata("cursor", _request, _httpHeaders), response);
    verify(_accessControl, never()).getRowColFilters(any(), any());

    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH,
        CommonConstants.Broker.DEFAULT_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH)).thenReturn(true);
    when(_accessControl.getRowColFilters(any(), eq("analytics.events")))
        .thenReturn(TableRowColAccessResultImpl.unrestricted());
    assertSame(_resource.getSqlQueryMetadata("cursor", _request, _httpHeaders), response);
    when(_accessControl.getRowColFilters(any(), eq("analytics.events")))
        .thenReturn(new TableRowColAccessResultImpl(List.of("region = 'US'")));
    assertCursorReadDenied();
  }

  private void assertCursorReadDenied()
      throws Exception {
    WebApplicationException denied = expectThrows(WebApplicationException.class,
        () -> _resource.getSqlQueryMetadata("cursor", _request, _httpHeaders));
    assertEquals(denied.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    _resource.getSqlQueryResult("cursor", 0, 10, _request, _httpHeaders, _asyncResponse);
    ArgumentCaptor<WebApplicationException> error = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(_asyncResponse).resume(error.capture());
    assertEquals(error.getValue().getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    verify(_responseStore, never()).handleCursorRequest("cursor", 0, 10);
  }

  private CursorResponseNative mockStoredCursor()
      throws Exception {
    CursorResponseNative response = new CursorResponseNative();
    Set<String> tables = Set.of("analytics.events");
    response.setTablesQueried(tables);
    response.setAuthorizedQueryTables(tables);
    response.setAuthorizedLogicalTables(Set.of());
    response.setAuthorizedPhysicalTables(Set.of());
    when(_responseStore.exists("cursor")).thenReturn(true);
    when(_responseStore.readResponse("cursor")).thenReturn(response);
    when(_request.getHeaderNames()).thenReturn(List.of());
    when(_request.getRequestURL()).thenReturn(new StringBuilder("http://localhost/responseStore/cursor"));
    when(_accessControlFactory.create()).thenReturn(_accessControl);
    when(_accessControl.authorize(any(), eq(tables))).thenReturn(TableAuthorizationResult.success());
    when(_accessControl.authorize(_httpHeaders, TargetType.TABLE, "analytics.events", Actions.Table.QUERY))
        .thenReturn(BasicAuthorizationResultImpl.success());
    return response;
  }
}
