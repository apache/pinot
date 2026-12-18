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
package org.apache.pinot.broker.requesthandler;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.broker.grpc.GrpcRequesterIdentity;
import org.apache.pinot.common.cursors.AbstractResponseStore;
import org.apache.pinot.common.proto.Broker;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.CursorResponseNative;
import org.apache.pinot.common.response.broker.QueryProcessingException;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.trace.DefaultRequestContext;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Grpc;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


/// Tests that [BrokerRequestHandlerDelegate] answers a DML statement with an error rather than handing it to a query
/// engine: the gRPC and custom request containers reach the delegate without the authorization of the REST endpoint,
/// which is the only path a `DELETE` is authorized and executed on. Also checks the engine restriction for refreshes.
public class BrokerRequestHandlerDelegateTest {

  @Test
  public void testCursorStoresAllAuthorizedLookupTables()
      throws Exception {
    BaseSingleStageBrokerRequestHandler singleStageHandler = mock(BaseSingleStageBrokerRequestHandler.class);
    AbstractResponseStore responseStore = mock(AbstractResponseStore.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(singleStageHandler, null, null,
        responseStore);
    BrokerResponseNative response = new BrokerResponseNative();
    response.setRequestId("cursor");
    response.setTablesQueried(Set.of("events"));
    Set<String> queryTables = Set.of("events_OFFLINE", "source");
    when(singleStageHandler.canStoreCursor(null, null, queryTables)).thenReturn(true);
    when(singleStageHandler.handleRequest(any(), any(), any(), any(), any())).thenAnswer(invocation -> {
      RequestContext requestContext = invocation.getArgument(3);
      requestContext.addAuthorizedLookupTables(Set.of("first_OFFLINE"));
      requestContext.addAuthorizedLookupTables(Set.of("second_OFFLINE"));
      requestContext.addCursorSubqueryTables(Set.of("source"));
      requestContext.addAuthorizedQueryTable("source");
      requestContext.addAuthorizedQueryTable("events_OFFLINE");
      return response;
    });
    CursorResponseNative cursor = new CursorResponseNative();
    when(responseStore.handleCursorRequest("cursor", 0, 10)).thenReturn(cursor);

    SqlNodeAndOptions query = CalciteSqlParser.compileToSqlNodeAndOptions("SELECT 1");
    query.setExtraOptions(Map.of(QueryOptionKey.GET_CURSOR, "true", QueryOptionKey.CURSOR_NUM_ROWS, "10"));
    RequestContext customContext = mock(RequestContext.class, CALLS_REAL_METHODS);
    assertSame(delegate.handleRequest(JsonUtils.newObjectNode().put(Request.SQL, "SELECT 1"), query, null,
        customContext, null), cursor);
    verify(responseStore).storeResponse(response, Set.of("first_OFFLINE", "second_OFFLINE"), Set.of("source"),
        queryTables);
    assertNull(customContext.getAuthorizedQueryTables());
    assertNull(customContext.getAuthorizedLookupTables());
    assertNull(customContext.getCursorSubqueryTables());
  }

  @Test
  public void testFilteredResultIsRejectedBeforeFirstPage()
      throws Exception {
    BaseSingleStageBrokerRequestHandler handler = mock(BaseSingleStageBrokerRequestHandler.class);
    AbstractResponseStore store = mock(AbstractResponseStore.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(handler, null, null, store);
    BrokerResponseNative result = new BrokerResponseNative();
    result.setTablesQueried(Set.of("events"));
    result.setRLSFiltersApplied(true);
    DataSchema schema =
        new DataSchema(new String[]{"id"}, new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.INT});
    result.setResultTable(new ResultTable(schema, List.of(new Object[]{1}, new Object[]{2})));
    when(handler.handleRequest(any(), any(), any(), any(), any())).thenReturn(result);
    when(handler.canStoreCursor(null, null, Set.of("events"))).thenReturn(true);

    String sql = "SELECT id FROM events";
    SqlNodeAndOptions query = CalciteSqlParser.compileToSqlNodeAndOptions(sql);
    query.setExtraOptions(Map.of(QueryOptionKey.GET_CURSOR, "true", QueryOptionKey.CURSOR_NUM_ROWS, "1"));
    RequestContext context = new DefaultRequestContext();
    context.addAuthorizedQueryTable("events");
    BrokerResponse response = delegate.handleRequest(JsonUtils.newObjectNode().put(Request.SQL, sql), query, null,
        context, null);
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertTrue(response.getExceptions().get(0).getMessage().contains("regular query"));
    assertNull(response.getResultTable());
    verifyNoInteractions(store);
  }

  @Test
  public void testMultiStageCursorChecksSubqueriesBeforeStoring()
      throws Exception {
    MultiStageBrokerRequestHandler handler = mock(MultiStageBrokerRequestHandler.class);
    AbstractResponseStore store = mock(AbstractResponseStore.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(null, handler, null, store);
    BrokerResponseNative result = new BrokerResponseNative();
    result.setTablesQueried(Set.of("events"));
    when(handler.handleRequest(any(), any(), any(), any(), any())).thenReturn(result);
    RequestContext context = new DefaultRequestContext();
    context.addCursorSubqueryTables(Set.of("categories"));
    String sql = "SELECT id FROM events";
    SqlNodeAndOptions query = CalciteSqlParser.compileToSqlNodeAndOptions(sql);
    query.setExtraOptions(Map.of(QueryOptionKey.USE_MULTISTAGE_ENGINE, "true", QueryOptionKey.GET_CURSOR, "true",
        QueryOptionKey.CURSOR_NUM_ROWS, "1"));

    BrokerResponse response = delegate.handleRequest(JsonUtils.newObjectNode().put(Request.SQL, sql), query, null,
        context, null);
    verify(handler).canStoreCursor(null, null, Set.of("events", "categories"));
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    verifyNoInteractions(store);
  }

  @Test
  public void testOrdinaryQueryDoesNotInitializeCustomCursorScope()
      throws Exception {
    BaseSingleStageBrokerRequestHandler handler = mock(BaseSingleStageBrokerRequestHandler.class);
    AbstractResponseStore store = mock(AbstractResponseStore.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(handler, null, null, store);
    BrokerResponseNative response = new BrokerResponseNative();
    when(handler.handleRequest(any(), any(), any(), any(), any())).thenReturn(response);

    SqlNodeAndOptions query = CalciteSqlParser.compileToSqlNodeAndOptions("SELECT 1");
    query.setExtraOptions(Map.of(QueryOptionKey.GET_CURSOR, "false"));
    RequestContext customContext = mock(RequestContext.class, CALLS_REAL_METHODS);
    assertSame(delegate.handleRequest(JsonUtils.newObjectNode().put(Request.SQL, "SELECT 1"), query, null,
        customContext, null), response);
    verify(customContext, never()).getAuthorizedQueryTables();
    verify(customContext, never()).getAuthorizedLookupTables();
    verify(customContext, never()).getCursorSubqueryTables();
    verifyNoInteractions(store);
  }

  @Test
  public void testDeleteDoesNotReachTheQueryEngines()
      throws Exception {
    BaseSingleStageBrokerRequestHandler singleStageHandler = mock(BaseSingleStageBrokerRequestHandler.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(singleStageHandler, null, null, null);

    // gRPC and custom containers bypass the REST authorization path.
    RequestContext requestContext = new DefaultRequestContext();
    BrokerResponse response = delegate.handleRequest(
        JsonUtils.newObjectNode().put(Request.SQL, "DELETE FROM myTable WHERE col1 = 'a'"), null, null, requestContext,
        null);
    assertEquals(response.getExceptions().size(), 1);
    QueryProcessingException exception = response.getExceptions().get(0);
    assertEquals(exception.getErrorCode(), QueryErrorCode.SQL_PARSING.getId());
    assertTrue(exception.getMessage().contains("broker SQL endpoint"), exception.getMessage());
    assertEquals(requestContext.getErrorCode(), QueryErrorCode.SQL_PARSING.getId());
    verify(singleStageHandler, never()).handleRequest(any(), any(), any(), any(), any());
  }

  @Test
  public void testNamedMaterializedViewRefreshReachesMultiStageValidation()
      throws Exception {
    MultiStageBrokerRequestHandler multiStageHandler = mock(MultiStageBrokerRequestHandler.class);
    BaseSingleStageBrokerRequestHandler singleStageHandler = mock(BaseSingleStageBrokerRequestHandler.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(singleStageHandler, multiStageHandler,
        null, null);
    GrpcRequesterIdentity identity = GrpcRequesterIdentity.fromRequest(Broker.BrokerRequest.newBuilder()
        .putMetadata(Grpc.MATERIALIZED_VIEW_REFRESH, "true").putMetadata(Grpc.MATERIALIZED_VIEW_NAME, "mv_OFFLINE")
        .build());
    BrokerResponse denied = new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION, "Source policy rejected refresh");
    when(multiStageHandler.handleRequest(any(), any(), any(), any(), any())).thenReturn(denied);
    assertSame(delegate.handleRequest(JsonUtils.newObjectNode().put(Request.SQL,
        "SET useMultistageEngine = true; SELECT COUNT(*) FROM testTable"), null, identity, new DefaultRequestContext(),
        null), denied);
  }

  @Test
  public void testMaterializedViewRefreshDoesNotReachMultistageEngine()
      throws Exception {
    BaseSingleStageBrokerRequestHandler singleStageHandler = mock(BaseSingleStageBrokerRequestHandler.class);
    MultiStageBrokerRequestHandler multiStageHandler = mock(MultiStageBrokerRequestHandler.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(singleStageHandler, multiStageHandler,
        null, null);
    GrpcRequesterIdentity identity = GrpcRequesterIdentity.fromRequest(Broker.BrokerRequest.newBuilder()
        .putMetadata(Grpc.MATERIALIZED_VIEW_REFRESH, "true").build());

    RequestContext requestContext = new DefaultRequestContext();
    BrokerResponse response = delegate.handleRequest(JsonUtils.newObjectNode()
        .put(Request.SQL, "SET useMultistageEngine = true; SELECT COUNT(*) FROM testTable"), null, identity,
        requestContext, null);

    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    assertEquals(requestContext.getErrorCode(), QueryErrorCode.QUERY_VALIDATION.getId());
    verifyNoInteractions(singleStageHandler, multiStageHandler);
  }
}
