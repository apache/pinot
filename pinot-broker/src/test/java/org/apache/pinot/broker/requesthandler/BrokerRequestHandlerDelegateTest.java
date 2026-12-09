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

import java.util.Map;
import java.util.Set;
import org.apache.pinot.broker.grpc.GrpcRequesterIdentity;
import org.apache.pinot.common.cursors.AbstractResponseStore;
import org.apache.pinot.common.proto.Broker;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.CursorResponseNative;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.trace.DefaultRequestContext;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Grpc;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request;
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


/// Tests query engine selection for materialized-view refresh and cursor dependency handoff.
public class BrokerRequestHandlerDelegateTest {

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

  @Test
  public void testCursorStoresAllAuthorizedLookupTables()
      throws Exception {
    BaseSingleStageBrokerRequestHandler singleStageHandler = mock(BaseSingleStageBrokerRequestHandler.class);
    AbstractResponseStore responseStore = mock(AbstractResponseStore.class);
    BrokerRequestHandlerDelegate delegate = new BrokerRequestHandlerDelegate(singleStageHandler, null, null,
        responseStore);
    BrokerResponseNative response = new BrokerResponseNative();
    response.setRequestId("cursor");
    when(singleStageHandler.handleRequest(any(), any(), any(), any(), any())).thenAnswer(invocation -> {
      RequestContext requestContext = invocation.getArgument(3);
      requestContext.addAuthorizedLookupTables(Set.of("first_OFFLINE"));
      requestContext.addAuthorizedLookupTables(Set.of("second_OFFLINE"));
      requestContext.addCursorSubqueryTables(Set.of("source"));
      return response;
    });
    CursorResponseNative cursor = new CursorResponseNative();
    when(responseStore.handleCursorRequest("cursor", 0, 10)).thenReturn(cursor);

    SqlNodeAndOptions query = CalciteSqlParser.compileToSqlNodeAndOptions("SELECT 1");
    query.setExtraOptions(Map.of(QueryOptionKey.GET_CURSOR, "true", QueryOptionKey.CURSOR_NUM_ROWS, "10"));
    RequestContext customContext = mock(RequestContext.class, CALLS_REAL_METHODS);
    assertSame(delegate.handleRequest(JsonUtils.newObjectNode().put(Request.SQL, "SELECT 1"), query, null,
        customContext, null), cursor);
    verify(responseStore).storeResponse(response, Set.of("first_OFFLINE", "second_OFFLINE"), Set.of("source"));
    assertNull(customContext.getAuthorizedLookupTables());
    assertNull(customContext.getCursorSubqueryTables());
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
    verify(customContext, never()).getAuthorizedLookupTables();
    verify(customContext, never()).getCursorSubqueryTables();
    verifyNoInteractions(store);
  }
}
