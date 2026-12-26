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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;
import javax.annotation.Nullable;
import javax.ws.rs.ForbiddenException;
import javax.ws.rs.NotAuthorizedException;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.AsyncResponse;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.api.HttpRequesterIdentity;
import org.apache.pinot.broker.broker.AccessControlFactory;
import org.apache.pinot.broker.broker.AllowAllAccessControlFactory;
import org.apache.pinot.broker.broker.BasicAuthAccessControlFactory;
import org.apache.pinot.broker.requesthandler.BrokerRequestHandlerDelegate;
import org.apache.pinot.broker.requesthandler.MultiStageBrokerRequestHandler;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.metrics.BrokerMeter;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.PinotBrokerTimeSeriesResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.ResultTable;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.core.query.executor.sql.SqlQueryExecutor;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.auth.BasicAuthorizationResultImpl;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.auth.TableRowColAccessResult;
import org.apache.pinot.spi.auth.TableRowColAccessResultImpl;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.trace.QueryFingerprint;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.sql.parsers.dml.DataManipulationStatement;
import org.apache.pinot.sql.parsers.dml.DataManipulationStatementParser;
import org.apache.pinot.sql.parsers.dml.DeleteStatement;
import org.glassfish.grizzly.http.server.Request;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.utils.CommonConstants.Controller.PINOT_QUERY_ERROR_CODE_HEADER;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class PinotClientRequestTest {

  @Mock
  private SqlQueryExecutor _sqlQueryExecutor;
  @Mock
  private BrokerRequestHandlerDelegate _requestHandler;
  @Mock
  private MultiStageBrokerRequestHandler _multiStageHandler;
  @Mock
  private BrokerMetrics _brokerMetrics;
  @Mock
  private Executor _executor;
  @Mock
  private HttpClientConnectionManager _httpConnMgr;
  @Mock
  private HttpHeaders _httpHeaders;
  @Mock
  private AccessControlFactory _accessControlFactory;
  @Mock
  private TableCache _tableCache;
  @Mock
  private PinotConfiguration _brokerConf;
  @InjectMocks
  private PinotClientRequest _pinotClientRequest;

  @BeforeMethod
  public void setUp() {
    MockitoAnnotations.openMocks(this);
    when(_tableCache.getTableNameMap()).thenReturn(Map.of());
    when(_tableCache.getLogicalTableNameMap()).thenReturn(Map.of());
    when(_accessControlFactory.create()).thenReturn(new AllowAllAccessControlFactory().create());
    when(_requestHandler.getMultiStageBrokerRequestHandler()).thenReturn(_multiStageHandler);
    when(_multiStageHandler.createCompilationValidationEnvironment(any(), any(), any(), anyBoolean()))
        .thenAnswer(invocation -> {
          TableCache tableCache = invocation.getArgument(2);
          return new QueryEnvironment(QueryEnvironment.configBuilder().requestId(-1L)
              .database(DatabaseUtils.extractDatabaseFromQueryRequest(invocation.getArgument(1),
                  invocation.getArgument(0)))
              .tableCache(tableCache).isCaseSensitive(!tableCache.isIgnoreCase()).build());
        });
    doAnswer(invocation -> {
      Runnable runnable = invocation.getArgument(0);
      runnable.run();
      return null;
    }).when(_executor).execute(any(Runnable.class));
    // The log line of a DELETE redacts the predicate with the SQL redaction mode of the query log, which the mock
    // configuration must answer (the mock answers null for a String property)
    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_QUERY_LOG_SQL_REDACTION,
        CommonConstants.Broker.DEFAULT_BROKER_QUERY_LOG_SQL_REDACTION))
        .thenReturn(CommonConstants.Broker.DEFAULT_BROKER_QUERY_LOG_SQL_REDACTION);
  }

  @Test
  public void testGetPinotQueryResponse()
      throws Exception {

    // for successful query result the 'X-Pinot-Error-Code' should be -1
    BrokerResponse emptyResultBrokerResponse = BrokerResponseNative.EMPTY_RESULT;
    Response successfulResponse =
        PinotClientRequest.getPinotQueryResponse(emptyResultBrokerResponse, _httpHeaders, _brokerMetrics);
    assertEquals(successfulResponse.getStatus(), Response.Status.OK.getStatusCode());
    Assert.assertTrue(successfulResponse.getHeaders().containsKey(PINOT_QUERY_ERROR_CODE_HEADER));
    assertEquals(successfulResponse.getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).size(), 1);
    assertEquals(successfulResponse.getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).get(0), -1);

    // for failed query result the 'X-Pinot-Error-Code' should be Error code fo exception.
    BrokerResponse tableDoesNotExistBrokerResponse = BrokerResponseNative.TABLE_DOES_NOT_EXIST;
    Response tableDoesNotExistResponse =
        PinotClientRequest.getPinotQueryResponse(tableDoesNotExistBrokerResponse, _httpHeaders, _brokerMetrics);
    assertEquals(tableDoesNotExistResponse.getStatus(), Response.Status.OK.getStatusCode());
    Assert.assertTrue(tableDoesNotExistResponse.getHeaders().containsKey(PINOT_QUERY_ERROR_CODE_HEADER));
    assertEquals(tableDoesNotExistResponse.getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).size(), 1);
    assertEquals(tableDoesNotExistResponse.getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).get(0),
        QueryErrorCode.TABLE_DOES_NOT_EXIST.getId());

    // for failed query result the response code should be corresponding http response code of the Error code if
    // USE_HTTP_STATUS_FOR_ERRORS_HEADER is set to true.
    when(_httpHeaders.getHeaderString(
        CommonConstants.Broker.USE_HTTP_STATUS_FOR_ERRORS_HEADER)).thenReturn("true");
    Response tableDoesNotExistResponseWithHttpResponseCode =
        PinotClientRequest.getPinotQueryResponse(tableDoesNotExistBrokerResponse, _httpHeaders, _brokerMetrics);
    assertEquals(tableDoesNotExistResponseWithHttpResponseCode.getStatus(), Response.Status.NOT_FOUND.getStatusCode());
    Assert.assertTrue(
        tableDoesNotExistResponseWithHttpResponseCode.getHeaders().containsKey(PINOT_QUERY_ERROR_CODE_HEADER));
    assertEquals(tableDoesNotExistResponseWithHttpResponseCode.getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).size(),
        1);
    assertEquals(tableDoesNotExistResponseWithHttpResponseCode.getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).get(0),
        QueryErrorCode.TABLE_DOES_NOT_EXIST.getId());
  }

  @Test
  public void testPinotQueryComparisonApiSameQuery() throws Exception {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());
    when(_requestHandler.handleRequest(any(), any(), any(), any(), any()))
        .thenReturn(BrokerResponseNative.EMPTY_RESULT);
    _pinotClientRequest.processSqlQueryWithBothEnginesAndCompareResults("{\"sql\": \"SELECT * FROM mytable\"}",
        asyncResponse, request, null);

    ArgumentCaptor<JsonNode> requestCaptor = ArgumentCaptor.forClass(JsonNode.class);
    ArgumentCaptor<SqlNodeAndOptions> sqlNodeAndOptionsCaptor = ArgumentCaptor.forClass(SqlNodeAndOptions.class);
    verify(_requestHandler, times(2)).handleRequest(requestCaptor.capture(), sqlNodeAndOptionsCaptor.capture(),
        any(), any(), any());
    verify(asyncResponse, times(1)).resume(any(Response.class));

    assertEquals(requestCaptor.getAllValues().size(), 2);
    assertEquals(requestCaptor.getAllValues().get(0).get("sql").asText(), "SELECT * FROM mytable");
    assertEquals(requestCaptor.getAllValues().get(1).get("sql").asText(), "SELECT * FROM mytable");

    assertEquals(sqlNodeAndOptionsCaptor.getAllValues().size(), 2);
    assertFalse(sqlNodeAndOptionsCaptor.getAllValues().get(0).getOptions()
        .containsKey(CommonConstants.Broker.Request.QueryOptionKey.USE_MULTISTAGE_ENGINE));
    assertEquals(sqlNodeAndOptionsCaptor.getAllValues().get(1).getOptions()
        .get(CommonConstants.Broker.Request.QueryOptionKey.USE_MULTISTAGE_ENGINE), "true");
  }

  @Test
  public void testPinotQueryComparisonApiDifferentQuery() throws Exception {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());
    when(_requestHandler.handleRequest(any(), any(), any(), any(), any()))
        .thenReturn(BrokerResponseNative.EMPTY_RESULT);
    _pinotClientRequest.processSqlQueryWithBothEnginesAndCompareResults("{\"sqlV1\": \"SELECT v1 FROM mytable\","
            + "\"sqlV2\": \"SELECT v2 FROM mytable\"}", asyncResponse, request, null);

    ArgumentCaptor<JsonNode> requestCaptor = ArgumentCaptor.forClass(JsonNode.class);
    verify(_requestHandler, times(2)).handleRequest(requestCaptor.capture(), any(), any(), any(), any());
    verify(asyncResponse, times(1)).resume(any(Response.class));

    assertEquals(requestCaptor.getAllValues().size(), 2);
    assertEquals(requestCaptor.getAllValues().get(0).get("sql").asText(), "SELECT v1 FROM mytable");
    assertEquals(requestCaptor.getAllValues().get(1).get("sql").asText(), "SELECT v2 FROM mytable");
  }

  @Test
  public void testPinotQueryComparisonApiMissingV2Sql() throws Exception {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());
    // Payload has v1sql but is missing v2sql (and also missing the unified 'sql' field)
    _pinotClientRequest.processSqlQueryWithBothEnginesAndCompareResults("{\"v1sql\": \"SELECT v1 FROM mytable\"}",
        asyncResponse, request, null);

    verify(_requestHandler, never()).handleRequest(any(), any(), any(), any(), any());
    ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testProcessSqlWithMultiStageQueryEnginePostMissingSql() {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    _pinotClientRequest.processSqlWithMultiStageQueryEnginePost("{}", asyncResponse, false, 0, request, null);

    ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testProcessSqlWithMultiStageQueryEnginePostInvalidJson() {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    _pinotClientRequest.processSqlWithMultiStageQueryEnginePost("{bad json", asyncResponse, false, 0, request, null);

    ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testPinotQueryComparisonApiInvalidJson() {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    _pinotClientRequest.processSqlQueryWithBothEnginesAndCompareResults("{bad json", asyncResponse, request, null);

    ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testPinotQueryComparison() throws Exception {
    // Aggregation type difference

    BrokerResponse v1BrokerResponse = new BrokerResponseNative();
    DataSchema v1DataSchema = new DataSchema(new String[]{"sum(col)"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.DOUBLE});
    v1BrokerResponse.setResultTable(new ResultTable(v1DataSchema, List.<Object[]>of(new Object[]{1234})));

    BrokerResponse v2BrokerResponse = new BrokerResponseNative();
    DataSchema v2DataSchema = new DataSchema(new String[]{"EXPR$0"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.LONG});
    v2BrokerResponse.setResultTable(new ResultTable(v2DataSchema, List.<Object[]>of(new Object[]{1234})));

    ObjectNode comparisonResponse = (ObjectNode) PinotClientRequest.getPinotQueryComparisonResponse(
        "SELECT SUM(col) FROM mytable", v1BrokerResponse, v2BrokerResponse).getEntity();

    List<String> comparisonAnalysis = new ObjectMapper().readerFor(new TypeReference<List<String>>() { })
        .readValue(comparisonResponse.get("comparisonAnalysis"));

    assertEquals(comparisonAnalysis.size(), 1);
    Assert.assertTrue(comparisonAnalysis.get(0).contains("v1 type: DOUBLE, v2 type: LONG"));

    // Default limit in v1

    v1DataSchema = new DataSchema(new String[]{"col1"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING});
    v2DataSchema = new DataSchema(new String[]{"col1"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING});
    List<Object[]> rows = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      rows.add(new Object[]{i});
    }
    v1BrokerResponse.setResultTable(new ResultTable(v1DataSchema, new ArrayList<>(rows)));
    for (int i = 10; i < 100; i++) {
      rows.add(new Object[]{i});
    }
    v2BrokerResponse.setResultTable(new ResultTable(v2DataSchema, new ArrayList<>(rows)));

    comparisonResponse = (ObjectNode) PinotClientRequest.getPinotQueryComparisonResponse(
        "SELECT col1 FROM mytable", v1BrokerResponse, v2BrokerResponse).getEntity();

    comparisonAnalysis = new ObjectMapper().readerFor(new TypeReference<List<String>>() { })
        .readValue(comparisonResponse.get("comparisonAnalysis"));

    assertEquals(comparisonAnalysis.size(), 1);
    Assert.assertTrue(comparisonAnalysis.get(0).contains("Mismatch in number of rows returned"));
  }

  @Test
  public void testGetQueryFingerprintSuccess() throws Exception {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    // single stage query
    String requestJson = "{\"sql\": \"SELECT * FROM myTable WHERE id IN (1, 2, 3)\"}";
    Response response = _pinotClientRequest.getQueryFingerprint(requestJson, request, null);

    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());
    QueryFingerprint fingerprint = (QueryFingerprint) response.getEntity();
    Assert.assertNotNull(fingerprint, "Valid Single-stage query should return a non-null QueryFingerprint object");
    Assert.assertNotNull(fingerprint.getQueryHash(),
        "Valid Single-stage query fingerprint should contain a non-null query hash");
    Assert.assertNotNull(fingerprint.getFingerprint(),
        "Valid Single-stage query fingerprint should contain a non-null SQL fingerprint");
    assertEquals(fingerprint.getFingerprint(), "SELECT * FROM `myTable` WHERE `id` IN (?)",
        "Valid Single-stage query fingerprint should normalize literals to placeholders");

    // multi stage query
    requestJson = "{\"sql\": \"SET useMultistageEngine=true; \\n"
        + "SELECT * FROM table1 t1 LEFT JOIN table2 t2 ON t1.id = t2.id WHERE t1.col1 > 100\"}";
    response = _pinotClientRequest.getQueryFingerprint(requestJson, request, null);

    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());
    fingerprint = (QueryFingerprint) response.getEntity();
    Assert.assertNotNull(fingerprint, "Valid Multi-stage query should return a non-null QueryFingerprint object");
    Assert.assertNotNull(fingerprint.getQueryHash(),
        "Valid Multi-stage query fingerprint should contain a non-null query hash");
    Assert.assertNotNull(fingerprint.getFingerprint(),
        "Valid Multi-stage query fingerprint should contain a non-null SQL fingerprint");
    assertEquals(fingerprint.getFingerprint(),
        "SELECT * FROM `table1` AS `t1` LEFT JOIN `table2` AS `t2` ON `t1`.`id` = `t2`.`id` WHERE `t1`.`col1` > ?",
        "Valid Multi-stage query fingerprint should normalize literals and preserve JOIN structure");
  }

  @Test
  public void testGetQueryFingerprintWithInvalidSql() throws Exception {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    String requestJson = "{\"sql\": \"INVALID SQL QUERY\"}";
    try {
      _pinotClientRequest.getQueryFingerprint(requestJson, request, null);
      Assert.fail("Expected BadRequestException");
    } catch (WebApplicationException wae) {
      assertEquals(wae.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode(),
          "Invalid SQL query should return BAD_REQUEST status");
    }
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testProcessSqlQueryPostMissingSql() {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    _pinotClientRequest.processSqlQueryPost("{}", asyncResponse, false, 0, request, null);

    ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testProcessSqlQueryPostInvalidJson() {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    _pinotClientRequest.processSqlQueryPost("{bad json", asyncResponse, false, 0, request, null);

    ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testDmlOnGetQueryEndpointReturnsError()
      throws Exception {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());
    when(request.getHeaderNames()).thenReturn(List.of());

    // A GET must not modify data, e.g. when a browser holding credentials follows a link
    _pinotClientRequest.processSqlQueryGet("DELETE FROM myTable WHERE col1 = 'a'", null, asyncResponse, request,
        _httpHeaders);

    ArgumentCaptor<Response> captor = ArgumentCaptor.forClass(Response.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).get(0),
        QueryErrorCode.SQL_PARSING.getId());
    verify(_sqlQueryExecutor, never()).executeDMLStatement(any(), any());
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
    verify(_requestHandler, never()).handleRequest(any(), any(), any(), any(), any());
  }

  @Test
  public void testDeleteWithACursorIsNotExecuted()
      throws Exception {
    // A cursor pages the rows of a query, which a DELETE does not return: the statement is rejected before the
    // cursor options are set on it and the cursor metric is counted, rather than executed with options it does not
    // support, which the client would then try to page
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    _pinotClientRequest.processSqlQueryPost(
        JsonUtils.newObjectNode().put("sql", "DELETE FROM myTable WHERE col1 = 'a'").toString(), asyncResponse, true,
        10, mockRequest(), _httpHeaders);

    assertErrorCode(asyncResponse, QueryErrorCode.SQL_PARSING);
    ArgumentCaptor<Response> captor = ArgumentCaptor.forClass(Response.class);
    verify(asyncResponse).resume(captor.capture());
    ByteArrayOutputStream responseBody = new ByteArrayOutputStream();
    ((StreamingOutput) captor.getValue().getEntity()).write(responseBody);
    String body = new String(responseBody.toByteArray(), StandardCharsets.UTF_8);
    assertTrue(body.contains("Unsupported SQL type - DML, cursors only support DQL."), body);
    verify(_sqlQueryExecutor, never()).executeDMLStatement(any(), any());
    verify(_requestHandler, never()).handleRequest(any(), any(), any(), any(), any());
    verify(_accessControlFactory, never()).create();
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.CURSOR_QUERIES_GLOBAL, 1L);
  }

  @Test
  public void testDeleteIsExecutedOnTheAuthorizedTable()
      throws Exception {
    RecordingAccessControl accessControl = new RecordingAccessControl();
    when(_accessControlFactory.create()).thenReturn(accessControl);
    // Table names are case-insensitive: the DELETE is authorized and executed on the table as it is defined
    when(_httpHeaders.getHeaderString(CommonConstants.DATABASE)).thenReturn("db1");
    when(_tableCache.isIgnoreCase()).thenReturn(true);
    when(_tableCache.getActualTableName("db1.MYTABLE")).thenReturn("db1.myTable");
    when(_sqlQueryExecutor.executeStatement(any(), any())).thenReturn(new BrokerResponseNative());

    AsyncResponse asyncResponse = postSql("DELETE FROM MYTABLE WHERE col1 = 'a'");

    assertSucceeded(asyncResponse);
    // The checks of a query on the table, then the right to delete rows
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [db1.myTable]",
        Actions.Table.QUERY + " TABLE db1.myTable", Actions.Table.DELETE_ROWS + " TABLE db1.myTable",
        "deleteRows db1.myTable"));
    // The executor receives the table the caller is authorized for, and the headers to forward to the APIs it calls
    DeleteStatement statement = executedDelete(Map.of("Authorization", "Basic abc"));
    assertEquals(statement.getTableName(), "db1.myTable");
    assertEquals(statement.getPredicate(), "col1 = 'a'");
    verify(_sqlQueryExecutor, never()).executeDMLStatement(any(), any());
    verify(_requestHandler, never()).handleRequest(any(), any(), any(), any(), any());
  }

  @Test
  public void testDeleteOnTheMultiStageEndpointIsAuthorized()
      throws Exception {
    RecordingAccessControl accessControl = new RecordingAccessControl();
    when(_accessControlFactory.create()).thenReturn(accessControl);
    knownTable("myTable");
    when(_sqlQueryExecutor.executeStatement(any(), any())).thenReturn(new BrokerResponseNative());

    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    _pinotClientRequest.processSqlWithMultiStageQueryEnginePost(
        JsonUtils.newObjectNode().put("sql", "DELETE FROM myTable WHERE col1 = 'a'").toString(), asyncResponse, false,
        0, mockRequest(), _httpHeaders);

    assertSucceeded(asyncResponse);
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [myTable]",
        Actions.Table.QUERY + " TABLE myTable",
        Actions.Table.DELETE_ROWS + " TABLE myTable", "deleteRows myTable"));
    assertEquals(executedDelete(Map.of("Authorization", "Basic abc")).getTableName(), "myTable");
  }

  @Test
  public void testDeleteIsExecutedWithTheAllowAllAccessControl()
      throws Exception {
    when(_accessControlFactory.create()).thenReturn(new AllowAllAccessControlFactory().create());
    knownTable("myTable");
    when(_sqlQueryExecutor.executeStatement(any(), any())).thenReturn(new BrokerResponseNative());

    assertSucceeded(postSql("DELETE FROM myTable WHERE col1 = 'a'"));
    assertEquals(executedDelete(Map.of("Authorization", "Basic abc")).getTableName(), "myTable");
  }

  @Test
  public void testDeleteFromAnUnknownTableIsNotExecuted()
      throws Exception {
    // A table the table cache does not know fails as for a query, but only once the caller is authorized for it
    RecordingAccessControl accessControl = new RecordingAccessControl();
    when(_accessControlFactory.create()).thenReturn(accessControl);

    assertErrorCode(postSql("DELETE FROM unknownTable WHERE col1 = 'a'"), QueryErrorCode.TABLE_DOES_NOT_EXIST);
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [unknownTable]",
        Actions.Table.QUERY + " TABLE unknownTable", Actions.Table.DELETE_ROWS + " TABLE unknownTable",
        "deleteRows unknownTable"));

    // A caller who is not authorized for the table does not learn that it does not exist
    when(_accessControlFactory.create()).thenReturn(new RecordingAccessControl(null, "deleteRows"));
    assertForbidden(postSql("DELETE FROM unknownTable WHERE col1 = 'a'"), "unknownTable", "deleteRows denied");
  }

  @Test
  public void testDeleteWithoutAWhereClauseIsAParsingError()
      throws Exception {
    when(_accessControlFactory.create()).thenReturn(new AllowAllAccessControlFactory().create());

    assertErrorCode(postSql("DELETE FROM myTable"), QueryErrorCode.SQL_PARSING);
  }

  @Test
  public void testDeleteFromALogicalTableIsAValidationError()
      throws Exception {
    // DELETE does not support logical tables, but the caller is authorized for the table before learning that it is
    // one, as for a table that does not exist
    when(_tableCache.getActualLogicalTableName("myLogicalTable")).thenReturn("myLogicalTable");
    RecordingAccessControl accessControl = new RecordingAccessControl();
    when(_accessControlFactory.create()).thenReturn(accessControl);

    assertErrorCode(postSql("DELETE FROM myLogicalTable WHERE col1 = 'a'"), QueryErrorCode.QUERY_VALIDATION);
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [myLogicalTable]",
        Actions.Table.QUERY + " TABLE myLogicalTable", Actions.Table.DELETE_ROWS + " TABLE myLogicalTable",
        "deleteRows myLogicalTable"));

    // A caller who is not authorized for the table does not learn that it is a logical table
    when(_accessControlFactory.create()).thenReturn(new RecordingAccessControl(null, "deleteRows"));
    String message = assertForbidden(postSql("DELETE FROM myLogicalTable WHERE col1 = 'a'"), "myLogicalTable",
        "deleteRows denied");
    assertFalse(message.contains("does not support logical tables"), message);
  }

  @Test
  public void testDeleteDenialNamesTheTableAsWritten()
      throws Exception {
    // Table names are case-insensitive: the caller is authorized for the table as it is defined, but a denial names
    // it as written, and does not echo the reason of the access control when it names the table it denied, which is
    // the name as defined, so that a caller who is not authorized for the table does not learn its name as defined
    when(_tableCache.getActualTableName("mytable")).thenReturn("MyTable");
    RecordingAccessControl accessControl = new RecordingAccessControl(null, "tables");
    when(_accessControlFactory.create()).thenReturn(accessControl);

    String message = assertForbidden(postSql("DELETE FROM mytable WHERE col1 = 'a'"), "mytable", null);
    assertEquals(message, "Permission denied to delete rows from table: mytable");
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [MyTable]"));

    // The denial of a table the table cache does not know is the same message, so that the caller does not learn
    // whether the table exists either
    clearInvocations(_brokerMetrics);
    accessControl._checks.clear();
    when(_tableCache.getActualTableName("mytable")).thenReturn(null);

    assertEquals(assertForbidden(postSql("DELETE FROM mytable WHERE col1 = 'a'"), "mytable", null), message);
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [mytable]"));
  }

  @Test
  public void testDeleteDenialKeepsTheReasonUnlessItNamesTheTableAsAWord()
      throws Exception {
    // The reason is only dropped when it names the table as a whole word: the default reason of an access control
    // written before DELETE existed, "does not allow deleting rows", is kept for a table named "row" (a reserved
    // word, hence quoted), though "rows" contains the name
    when(_accessControlFactory.create()).thenReturn(new AccessControl() {
      @Override
      public TableAuthorizationResult authorize(RequesterIdentity requesterIdentity, Set<String> tables) {
        return TableAuthorizationResult.success();
      }
    });
    assertForbidden(postSql("DELETE FROM \"row\" WHERE col1 = 'a'"), "row",
        "The access control of the broker does not allow deleting rows");

    // The table check names the table between brackets, "Authorization Failed for tables: [myTable]": a word is
    // delimited by any character but a letter, a digit or an underscore, so the reason is dropped
    clearInvocations(_brokerMetrics);
    when(_accessControlFactory.create()).thenReturn(new RecordingAccessControl(null, "tables"));
    assertEquals(assertForbidden(postSql("DELETE FROM myTable WHERE col1 = 'a'"), "myTable", null),
        "Permission denied to delete rows from table: myTable");
  }

  @Test
  public void testDeleteDenialOfATableNamedLikeATypeSuffixKeepsTheReason()
      throws Exception {
    // The raw name of a table literally named like a type suffix is empty: it is not looked for in the reason, which
    // an empty word would be found in (between the ":" and the space), so the reason, which names no table, is kept.
    // The fine-grained check of the right to delete rows is not run on the empty raw name either
    RecordingAccessControl accessControl = new RecordingAccessControl() {
      @Override
      public AuthorizationResult authorizeDeleteRows(RequesterIdentity requesterIdentity,
          @Nullable HttpHeaders httpHeaders, String tableName) {
        super.authorizeDeleteRows(requesterIdentity, httpHeaders, tableName);
        return new BasicAuthorizationResultImpl(false, "Principal: x is not granted the DELETE permission");
      }
    };
    when(_accessControlFactory.create()).thenReturn(accessControl);

    assertForbidden(postSql("DELETE FROM _OFFLINE WHERE col1 = 'a'"), "_OFFLINE",
        "Principal: x is not granted the DELETE permission");
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [_OFFLINE]",
        Actions.Table.QUERY + " TABLE _OFFLINE", Actions.Table.DELETE_ROWS + " TABLE _OFFLINE",
        "deleteRows _OFFLINE"));
  }

  @Test
  public void testDeleteIsForbiddenByAnAccessControlWrittenForBrokerRequestsOnly()
      throws Exception {
    // An access control that only implements the deprecated broker request check authorizes single-stage queries
    // (see AccessControlBackwardCompatibleTest), while its default table check throws UnsupportedOperationException:
    // it cannot authorize a DELETE, which is denied rather than failed as an uncaught error
    when(_accessControlFactory.create()).thenReturn(new AccessControl() {
      @Override
      public AuthorizationResult authorize(RequesterIdentity requesterIdentity) {
        return BasicAuthorizationResultImpl.success();
      }

      @Override
      public AuthorizationResult authorize(RequesterIdentity requesterIdentity, BrokerRequest brokerRequest) {
        return BasicAuthorizationResultImpl.success();
      }
    });

    assertForbidden(postSql("DELETE FROM myTable WHERE col1 = 'a'"), null,
        "The access control of the broker cannot authorize a DELETE: it implements the broker-request check only");
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
    verify(_tableCache, never()).getActualTableName(any());
  }

  @Test
  public void testDeleteWithAConflictingDatabaseHeaderIsAValidationError()
      throws Exception {
    when(_accessControlFactory.create()).thenReturn(new AllowAllAccessControlFactory().create());
    when(_httpHeaders.getHeaderString(CommonConstants.DATABASE)).thenReturn("db2");

    assertErrorCode(postSql("DELETE FROM db1.myTable WHERE col1 = 'a'"), QueryErrorCode.QUERY_VALIDATION);
  }

  @Test
  public void testDeleteWithoutTableCacheIsNotExecuted()
      throws Exception {
    // Broker applications using the legacy constructor do not bind a table cache.
    FieldUtils.writeField(_pinotClientRequest, "_tableCache", null, true);
    when(_accessControlFactory.create()).thenReturn(new AllowAllAccessControlFactory().create());

    AsyncResponse asyncResponse = postSql("DELETE FROM myTable WHERE col1 = 'a'");

    ArgumentCaptor<Response> captor = ArgumentCaptor.forClass(Response.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).get(0),
        QueryErrorCode.QUERY_VALIDATION.getId());
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteIsForbiddenByDefault()
      throws Exception {
    // An access control written before DELETE existed allows queries, but not deleting rows
    when(_accessControlFactory.create()).thenReturn(new AccessControl() {
      @Override
      public TableAuthorizationResult authorize(RequesterIdentity requesterIdentity, Set<String> tables) {
        return TableAuthorizationResult.success();
      }
    });

    assertForbidden(postSql("DELETE FROM myTable WHERE col1 = 'a'"), "myTable",
        "The access control of the broker does not allow deleting rows");
  }

  @DataProvider
  public Object[][] deleteChecks() {
    List<String> checks = List.of("broker", "tables []", "tables [myTable]", Actions.Table.QUERY + " TABLE myTable",
        Actions.Table.DELETE_ROWS + " TABLE myTable", "deleteRows myTable");
    return new Object[][]{
        // The probe without a table passes, as a denial names the tables it denies: the table check denies
        {"tables", checks.subList(0, 3)},
        {Actions.Table.QUERY, checks.subList(0, 4)},
        {Actions.Table.DELETE_ROWS, checks.subList(0, 5)},
        {"deleteRows", checks}
    };
  }

  @Test(dataProvider = "deleteChecks")
  public void testDeleteIsForbiddenByEachCheck(String deniedCheck, List<String> expectedChecks)
      throws Exception {
    RecordingAccessControl accessControl = new RecordingAccessControl(null, deniedCheck);
    when(_accessControlFactory.create()).thenReturn(accessControl);

    AsyncResponse asyncResponse = postSql("DELETE FROM myTable WHERE col1 = 'a'");

    // The table check names the table it denied ("Authorization Failed for tables: [myTable]"), as the basic auth
    // does: its reason is not sent to the caller, see testDeleteDenialNamesTheTableAsWritten
    String message = assertForbidden(asyncResponse, "myTable",
        deniedCheck.equals("tables") ? null : deniedCheck + " denied");
    if (deniedCheck.equals("tables")) {
      assertEquals(message, "Permission denied to delete rows from table: myTable");
    }
    assertEquals(accessControl._checks, expectedChecks);
  }

  @Test
  public void testDeleteFromATableWithATypeIsAuthorizedOnItsNameAndItsRawName()
      throws Exception {
    RecordingAccessControl accessControl = new RecordingAccessControl();
    when(_accessControlFactory.create()).thenReturn(accessControl);
    knownTable("myTable_OFFLINE");
    when(_sqlQueryExecutor.executeStatement(any(), any())).thenReturn(new BrokerResponseNative());

    assertSucceeded(postSql("DELETE FROM myTable_OFFLINE WHERE col1 = 'a'"));
    // The right to delete rows is checked on the table name, then on its raw name, which the controller checks
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [myTable_OFFLINE]",
        Actions.Table.QUERY + " TABLE myTable_OFFLINE", Actions.Table.DELETE_ROWS + " TABLE myTable_OFFLINE",
        Actions.Table.DELETE_ROWS + " TABLE myTable", "deleteRows myTable_OFFLINE"));
    assertEquals(executedDelete(Map.of("Authorization", "Basic abc")).getTableName(), "myTable_OFFLINE");
  }

  @Test
  public void testDeleteFromATableWithATypeIsForbiddenByTheDeleteRowsActionOnItsName()
      throws Exception {
    RecordingAccessControl accessControl =
        new RecordingAccessControl(null, Actions.Table.DELETE_ROWS + " TABLE myTable_OFFLINE");
    when(_accessControlFactory.create()).thenReturn(accessControl);

    // The reason of the access control names the table it denied: it is not sent to the caller, see
    // testDeleteDenialNamesTheTableAsWritten
    String message =
        assertForbidden(postSql("DELETE FROM myTable_OFFLINE WHERE col1 = 'a'"), "myTable_OFFLINE", null);
    assertEquals(message, "Permission denied to delete rows from table: myTable_OFFLINE");
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [myTable_OFFLINE]",
        Actions.Table.QUERY + " TABLE myTable_OFFLINE", Actions.Table.DELETE_ROWS + " TABLE myTable_OFFLINE"));
  }

  @Test
  public void testDeleteFromATableWithATypeIsForbiddenByTheDeleteRowsActionOnItsRawName()
      throws Exception {
    RecordingAccessControl accessControl =
        new RecordingAccessControl(null, Actions.Table.DELETE_ROWS + " TABLE myTable");
    when(_accessControlFactory.create()).thenReturn(accessControl);

    // The reason of the access control names the raw name it denied, which is the name as defined too: it is not
    // sent to the caller either
    String message =
        assertForbidden(postSql("DELETE FROM myTable_OFFLINE WHERE col1 = 'a'"), "myTable_OFFLINE", null);
    assertEquals(message, "Permission denied to delete rows from table: myTable_OFFLINE");
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [myTable_OFFLINE]",
        Actions.Table.QUERY + " TABLE myTable_OFFLINE", Actions.Table.DELETE_ROWS + " TABLE myTable_OFFLINE",
        Actions.Table.DELETE_ROWS + " TABLE myTable"));
  }

  @Test
  public void testDeleteIsForbiddenByTheFirstStepAccessControlBeforeLookingUpTheTable()
      throws Exception {
    // As for queries, a caller denied by the first-step access control does not learn about the tables, e.g. which
    // names are logical tables
    when(_tableCache.getActualLogicalTableName("myLogicalTable")).thenReturn("myLogicalTable");
    RecordingAccessControl accessControl = new RecordingAccessControl(null, "broker");
    when(_accessControlFactory.create()).thenReturn(accessControl);

    assertForbidden(postSql("DELETE FROM myLogicalTable WHERE col1 = 'a'"), null, "broker denied");
    assertEquals(accessControl._checks, List.of("broker"));
    verify(_tableCache, never()).getActualTableName(any());
    verify(_tableCache, never()).getActualLogicalTableName(any());
  }

  @DataProvider(name = "typedDeleteRlsTables")
  public Object[][] typedDeleteRlsTables() {
    return new Object[][]{
        {"myTable", List.of("rowFilters myTable_OFFLINE", "rowFilters myTable")},
        {"myTable_OFFLINE", List.of("rowFilters myTable_OFFLINE")}
    };
  }

  @Test(dataProvider = "typedDeleteRlsTables")
  public void testDeleteFromTypedTableIsForbiddenWhenRowLevelSecurityApplies(String filteredTable,
      List<String> expectedFilterLookups)
      throws Exception {
    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH,
        CommonConstants.Broker.DEFAULT_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH)).thenReturn(true);
    RecordingAccessControl accessControl = new RecordingAccessControl() {
      @Override
      public TableRowColAccessResult getRowColFilters(RequesterIdentity requesterIdentity, String table) {
        super.getRowColFilters(requesterIdentity, table);
        return table.equals(filteredTable)
            ? new TableRowColAccessResultImpl(List.of("region = 'US'"))
            : TableRowColAccessResultImpl.unrestricted();
      }
    };
    when(_accessControlFactory.create()).thenReturn(accessControl);

    assertForbidden(postSql("DELETE FROM myTable_OFFLINE WHERE region = 'EU'"), "myTable_OFFLINE",
        "Row-level security");
    assertEquals(accessControl._checks.stream().filter(check -> check.startsWith("rowFilters ")).toList(),
        expectedFilterLookups);
  }

  @Test
  public void testDeleteIsExecutedWhenNoRowLevelSecurityFilterApplies()
      throws Exception {
    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH,
        CommonConstants.Broker.DEFAULT_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH)).thenReturn(true);
    RecordingAccessControl accessControl = new RecordingAccessControl();
    when(_accessControlFactory.create()).thenReturn(accessControl);
    knownTable("myTable");
    when(_sqlQueryExecutor.executeStatement(any(), any())).thenReturn(new BrokerResponseNative());

    assertSucceeded(postSql("DELETE FROM myTable WHERE col1 = 'a'"));
    assertEquals(accessControl._checks, List.of("broker", "tables []", "tables [myTable]",
        Actions.Table.QUERY + " TABLE myTable", Actions.Table.DELETE_ROWS + " TABLE myTable", "deleteRows myTable",
        "rowFilters myTable"));
  }

  @Test
  public void testDeleteFromTypedTableOfATypedBasicAuthPrincipalWithRowLevelSecurityEnabled()
      throws Exception {
    // A basic auth principal whose `tables` list the typed name only cannot access the raw name: the row-level
    // security lookup must not consult it, as the access control refuses to answer for it
    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH,
        CommonConstants.Broker.DEFAULT_BROKER_ENABLE_ROW_COLUMN_LEVEL_AUTH)).thenReturn(true);
    Map<String, Object> config = new HashMap<>();
    config.put("principals", "typedDeleter,filteredDeleter");
    config.put("principals.typedDeleter.password", "typedsecret");
    config.put("principals.typedDeleter.tables", "myTable_OFFLINE");
    config.put("principals.typedDeleter.permissions", "read,delete");
    config.put("principals.filteredDeleter.password", "filteredsecret");
    config.put("principals.filteredDeleter.tables", "myTable_OFFLINE");
    config.put("principals.filteredDeleter.permissions", "read,delete");
    config.put("principals.filteredDeleter.myTable_OFFLINE.rls", "region = 'US'");
    BasicAuthAccessControlFactory accessControlFactory = new BasicAuthAccessControlFactory();
    accessControlFactory.init(new PinotConfiguration(config));
    when(_accessControlFactory.create()).thenReturn(accessControlFactory.create());
    knownTable("myTable_OFFLINE");
    when(_sqlQueryExecutor.executeStatement(any(), any())).thenReturn(new BrokerResponseNative());

    // A filter on the typed name refuses the statement
    assertForbidden(postSql("DELETE FROM myTable_OFFLINE WHERE col1 = 'a'",
        BasicAuthTokenUtils.toBasicAuthToken("filteredDeleter", "filteredsecret")), "myTable_OFFLINE",
        "Row-level security");

    // Without a filter, the statement is executed rather than failed by the lookup of the raw name
    String token = BasicAuthTokenUtils.toBasicAuthToken("typedDeleter", "typedsecret");
    assertSucceeded(postSql("DELETE FROM myTable_OFFLINE WHERE col1 = 'a'", token));
    assertEquals(executedDelete(Map.of(AccessControlFactory.HEADER_AUTHORIZATION, token)).getTableName(),
        "myTable_OFFLINE");
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testDeleteOfAnUnauthenticatedCallerIsUnauthorized()
      throws Exception {
    // An access control that authenticates the caller in its first step answers HTTP 401 before the table is looked
    // up, rather than the validation error of a logical table, which would tell the caller that it exists
    when(_tableCache.getActualLogicalTableName("myLogicalTable")).thenReturn("myLogicalTable");
    when(_accessControlFactory.create()).thenReturn(new AccessControl() {
      @Override
      public AuthorizationResult authorize(RequesterIdentity requesterIdentity) {
        throw new NotAuthorizedException("Basic");
      }
    });

    AsyncResponse asyncResponse = postSql("DELETE FROM myLogicalTable WHERE col1 = 'a'");

    ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getResponse().getStatus(), Response.Status.UNAUTHORIZED.getStatusCode());
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteLogMessageRedactsThePredicateAsTheQueryLog()
      throws Exception {
    // The literals of the predicate are the values a privacy-driven delete removes: the SQL redaction mode of the
    // query log applies to them. The client comes from headers the caller controls, and is only logged when the query
    // log logs client IPs
    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_QUERY_LOG_SQL_REDACTION,
        CommonConstants.Broker.DEFAULT_BROKER_QUERY_LOG_SQL_REDACTION)).thenReturn("full");
    SqlNodeAndOptions sqlNodeAndOptions =
        RequestUtils.parseQuery("DELETE FROM myTable WHERE email = 'alice@example.com'");
    DeleteStatement statement = resolvedDelete(sqlNodeAndOptions);
    HttpRequesterIdentity identity = PinotClientRequest.makeHttpIdentity(mockRequest("X-Forwarded-For", "10.0.0.1"));

    String message = _pinotClientRequest.deleteLogMessage(statement, sqlNodeAndOptions, identity);

    assertEquals(message, "Executing DELETE on table: myTable, predicate: REDACTED, options: [], client: unknown");
  }

  @Test
  public void testDeleteLogMessageFingerprintsTheStatementWhenTheQueryLogRedactsLiteralValues()
      throws Exception {
    // The literal_values mode keeps the shape of the statement, as it keeps the shape of a query, rather than
    // reporting a fingerprint that failed
    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_QUERY_LOG_SQL_REDACTION,
        CommonConstants.Broker.DEFAULT_BROKER_QUERY_LOG_SQL_REDACTION)).thenReturn("literal_values");
    SqlNodeAndOptions sqlNodeAndOptions =
        RequestUtils.parseQuery("DELETE FROM myTable WHERE email = 'alice@example.com'");
    DeleteStatement statement = resolvedDelete(sqlNodeAndOptions);
    HttpRequesterIdentity identity = PinotClientRequest.makeHttpIdentity(mockRequest("X-Forwarded-For", "10.0.0.1"));

    String message = _pinotClientRequest.deleteLogMessage(statement, sqlNodeAndOptions, identity);

    assertEquals(message, "Executing DELETE on table: myTable, predicate: DELETE FROM `myTable` WHERE `email` = ?, "
        + "options: [], client: unknown");
    assertFalse(message.contains("FINGERPRINT_FAILED"), message);
  }

  @Test
  public void testDeleteLogMessageIsASingleLine()
      throws Exception {
    // A line ending in a string literal or in a header is escaped, as in a logged query, so that it cannot forge a
    // log record
    when(_brokerConf.getProperty(CommonConstants.Broker.CONFIG_OF_BROKER_REQUEST_CLIENT_IP_LOGGING,
        CommonConstants.Broker.DEFAULT_BROKER_REQUEST_CLIENT_IP_LOGGING)).thenReturn(true);
    SqlNodeAndOptions sqlNodeAndOptions = RequestUtils.parseQuery("DELETE FROM myTable WHERE col1 = 'a\nb'");
    DeleteStatement statement = resolvedDelete(sqlNodeAndOptions);
    HttpRequesterIdentity identity =
        PinotClientRequest.makeHttpIdentity(mockRequest("X-Forwarded-For", "10.0.0.1\r\nforged log record"));

    String message = _pinotClientRequest.deleteLogMessage(statement, sqlNodeAndOptions, identity);

    assertEquals(message, "Executing DELETE on table: myTable, predicate: col1 = 'a\\nb', options: [], "
        + "client: 10.0.0.1\\r\\nforged log record");
  }

  @Test
  public void testInsertIntoFileIsNotAuthorizedAsADelete()
      throws Exception {
    when(_sqlQueryExecutor.executeDMLStatement(any(), any())).thenReturn(new BrokerResponseNative());

    postSql("INSERT INTO myTable FROM FILE 'file:///tmp/data'");

    // Executed as before: the minion task API that runs it authorizes the caller
    verify(_sqlQueryExecutor).executeDMLStatement(any(SqlNodeAndOptions.class),
        eq(Map.of("Authorization", "Basic abc")));
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
    verify(_accessControlFactory, never()).create();
  }

  /// Posts the SQL to `POST /query/sql` with basic auth credentials, and returns the response of the request.
  private AsyncResponse postSql(String sql)
      throws Exception {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    _pinotClientRequest.processSqlQueryPost(JsonUtils.newObjectNode().put("sql", sql).toString(), asyncResponse,
        false, 0, mockRequest(), _httpHeaders);
    return asyncResponse;
  }

  /// Posts the statement with the basic auth token, under the lower-case header name the access controls read.
  private AsyncResponse postSql(String sql, String authorization)
      throws Exception {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    _pinotClientRequest.processSqlQueryPost(JsonUtils.newObjectNode().put("sql", sql).toString(), asyncResponse,
        false, 0, mockRequest(AccessControlFactory.HEADER_AUTHORIZATION, authorization), _httpHeaders);
    return asyncResponse;
  }

  /// Makes the table cache know the table, under the name it is given.
  private void knownTable(String tableName) {
    when(_tableCache.getActualTableName(tableName)).thenReturn(tableName);
  }

  /// Resolves the table of the parsed `DELETE` with the table cache, as the query endpoint does.
  private DeleteStatement resolvedDelete(SqlNodeAndOptions sqlNodeAndOptions) {
    return ((DeleteStatement) DataManipulationStatementParser.parse(sqlNodeAndOptions))
        .resolveTableName(null, _tableCache);
  }

  private static Request mockRequest() {
    return mockRequest("Authorization", "Basic abc");
  }

  private static Request mockRequest(String headerName, String authorization) {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());
    when(request.getHeaderNames()).thenReturn(List.of(headerName));
    when(request.getHeaders(headerName)).thenReturn(List.of(authorization));
    return request;
  }

  private DeleteStatement executedDelete(Map<String, String> expectedHeaders) {
    ArgumentCaptor<DataManipulationStatement> captor = ArgumentCaptor.forClass(DataManipulationStatement.class);
    verify(_sqlQueryExecutor).executeStatement(captor.capture(), eq(expectedHeaders));
    DeleteStatement statement = (DeleteStatement) captor.getValue();
    assertTrue(statement.isResolved());
    return statement;
  }

  private static void assertSucceeded(AsyncResponse asyncResponse) {
    ArgumentCaptor<Response> captor = ArgumentCaptor.forClass(Response.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getStatus(), Response.Status.OK.getStatusCode());
    assertEquals(captor.getValue().getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).get(0), -1);
  }

  /// Asserts that the `DELETE` is answered with the error code, as a query is, rather than executed or failed with the
  /// generic HTTP 500 of an uncaught exception.
  private void assertErrorCode(AsyncResponse asyncResponse, QueryErrorCode expectedErrorCode) {
    ArgumentCaptor<Response> captor = ArgumentCaptor.forClass(Response.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getHeaders().get(PINOT_QUERY_ERROR_CODE_HEADER).get(0), expectedErrorCode.getId());
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  /// Asserts that the `DELETE` is denied with HTTP 403, and returns the message of the error. The message names the
  /// table (`null` if not expected) once the caller passed the first-step access control, and gives the reason of
  /// the access control (`null` if no reason is expected, e.g. one that names the table).
  private String assertForbidden(AsyncResponse asyncResponse, @Nullable String tableName, @Nullable String reason) {
    ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(asyncResponse).resume(captor.capture());
    WebApplicationException e = captor.getValue();
    assertEquals(e.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    if (tableName != null) {
      assertTrue(e.getMessage().contains("Permission denied to delete rows from table: " + tableName),
          e.getMessage());
    } else {
      assertTrue(e.getMessage().startsWith("Permission denied to delete rows. Reason: "), e.getMessage());
    }
    if (reason != null) {
      assertTrue(e.getMessage().contains(reason), e.getMessage());
    } else {
      assertFalse(e.getMessage().contains("Reason:"), e.getMessage());
    }
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.REQUEST_DROPPED_DUE_TO_ACCESS_ERROR, 1L);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
    return e.getMessage();
  }

  /// Access control that records its checks, denies the ones it is given by name ("broker", "tables", an action, or
  /// "deleteRows") or by description (e.g. an action on a table), and returns the row-level security filters it is
  /// given.
  private static class RecordingAccessControl implements AccessControl {
    private final List<String> _checks = new ArrayList<>();
    @Nullable
    private final List<String> _rowFilters;
    private final Set<String> _deniedChecks;

    RecordingAccessControl() {
      this(null);
    }

    RecordingAccessControl(@Nullable List<String> rowFilters, String... deniedChecks) {
      _rowFilters = rowFilters;
      _deniedChecks = Set.of(deniedChecks);
    }

    /// Denies the check if it is given by name (e.g. an action) or by description (e.g. an action on a table).
    private AuthorizationResult check(String check, String description) {
      _checks.add(description);
      if (_deniedChecks.contains(check)) {
        return new BasicAuthorizationResultImpl(false, check + " denied");
      }
      return _deniedChecks.contains(description)
          ? new BasicAuthorizationResultImpl(false, description + " denied")
          : BasicAuthorizationResultImpl.success();
    }

    @Override
    public AuthorizationResult authorize(RequesterIdentity requesterIdentity) {
      return check("broker", "broker");
    }

    @Override
    public TableAuthorizationResult authorize(RequesterIdentity requesterIdentity, Set<String> tables) {
      _checks.add("tables " + tables);
      return _deniedChecks.contains("tables")
          ? new TableAuthorizationResult(tables)
          : TableAuthorizationResult.success();
    }

    @Override
    public AuthorizationResult authorize(HttpHeaders httpHeaders, TargetType targetType, String targetId,
        String action) {
      return check(action, action + " " + targetType + " " + targetId);
    }

    @Override
    public TableRowColAccessResult getRowColFilters(RequesterIdentity requesterIdentity, String table) {
      _checks.add("rowFilters " + table);
      return _rowFilters != null
          ? new TableRowColAccessResultImpl(_rowFilters)
          : TableRowColAccessResultImpl.unrestricted();
    }

    @Override
    public AuthorizationResult authorizeDeleteRows(RequesterIdentity requesterIdentity,
        @Nullable HttpHeaders httpHeaders, String tableName) {
      return check("deleteRows", "deleteRows " + tableName);
    }
  }

  @Test
  public void testGetQueryFingerprintMissingSql() {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    try {
      _pinotClientRequest.getQueryFingerprint("{}", request, null);
      Assert.fail("Expected BadRequestException");
    } catch (WebApplicationException wae) {
      assertEquals(wae.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    }
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testGetQueryFingerprintInvalidJson() {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    try {
      _pinotClientRequest.getQueryFingerprint("{bad json", request, null);
      Assert.fail("Expected BadRequestException");
    } catch (WebApplicationException wae) {
      assertEquals(wae.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    }
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testCancelQueryWithInvalidId() {
    try {
      _pinotClientRequest.cancelQuery("not-a-number", false, 3000, false);
      Assert.fail("Expected WebApplicationException");
    } catch (WebApplicationException wae) {
      assertEquals(wae.getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    }
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.WEB_APPLICATION_EXCEPTIONS, 1L);
  }

  @Test
  public void testCancelQueryWithClientIdTrue() {
    try {
      _pinotClientRequest.cancelQuery("anything", true, 3000, false);
      Assert.fail("Expected WebApplicationException");
    } catch (WebApplicationException wae) {
      assertEquals(wae.getResponse().getStatus(), Response.Status.NOT_FOUND.getStatusCode());
    }
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
  }

  @Test
  public void testTimeSeriesAccessDeniedReturnsForbidden() {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());
    when(_requestHandler.handleTimeSeriesRequest(any(), any(), any(), any(), any(), any()))
        .thenThrow(QueryErrorCode.ACCESS_DENIED.asException("Permission denied."));
    when(request.getQueryString()).thenReturn("query=metric");

    AsyncResponse getResponse = mock(AsyncResponse.class);
    _pinotClientRequest.processTimeSeriesQueryEngine(getResponse, "promql", request, _httpHeaders);
    ArgumentCaptor<Response> response = ArgumentCaptor.forClass(Response.class);
    verify(getResponse).resume(response.capture());
    assertEquals(response.getValue().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    PinotBrokerTimeSeriesResponse promResponse = (PinotBrokerTimeSeriesResponse) response.getValue().getEntity();
    assertEquals(promResponse.getErrorType(), QueryErrorCode.ACCESS_DENIED.getDefaultMessage());

    AsyncResponse postResponse = mock(AsyncResponse.class);
    _pinotClientRequest.processTimeSeriesQueryEngine(JsonUtils.newObjectNode().put("language", "promql")
        .put("query", "metric"), postResponse, request, _httpHeaders);
    verify(postResponse).resume(response.capture());
    assertEquals(response.getValue().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    BrokerResponse pinotResponse = (BrokerResponse) response.getValue().getEntity();
    assertEquals(pinotResponse.getExceptions().get(0).getErrorCode(), QueryErrorCode.ACCESS_DENIED.getId());
  }

  @Test
  public void testProcessTimeSeriesQueryEngineMissingQuery() {
    AsyncResponse asyncResponse = mock(AsyncResponse.class);
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    _pinotClientRequest.processTimeSeriesQueryEngine(
        JsonUtils.newObjectNode(), asyncResponse, request, null);

    ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
    verify(asyncResponse).resume(captor.capture());
    assertEquals(captor.getValue().getResponse().getStatus(), Response.Status.BAD_REQUEST.getStatusCode());
    verify(_brokerMetrics).addMeteredGlobalValue(BrokerMeter.BAD_REQUEST_EXCEPTIONS, 1L);
    verify(_brokerMetrics, never()).addMeteredGlobalValue(BrokerMeter.UNCAUGHT_POST_EXCEPTIONS, 1L);
  }

  @Test
  public void testValidateSqlSyntaxSingleStage() throws Exception {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    String requestJson = "{\"sql\": \"SELECT * FROM myTable WHERE id > 10\"}";
    Response response = _pinotClientRequest.validateSqlSyntax(requestJson, request, null);

    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());
    SqlSyntaxValidationResponse body = (SqlSyntaxValidationResponse) response.getEntity();
    Assert.assertTrue(body.isValid(), "Valid single-stage query should parse successfully");
    assertEquals(body.getSqlType(), "DQL");
    Assert.assertNull(body.getErrorMessage());
  }

  @Test
  public void testValidateSqlSyntaxMultiStage() throws Exception {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    String requestJson = "{\"sql\": \"SET useMultistageEngine=true; \\n"
        + "SELECT * FROM t1 LEFT JOIN t2 ON t1.id = t2.id WHERE t1.col1 > 100\"}";
    Response response = _pinotClientRequest.validateSqlSyntax(requestJson, request, null);

    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());
    SqlSyntaxValidationResponse body = (SqlSyntaxValidationResponse) response.getEntity();
    Assert.assertTrue(body.isValid(), "Valid multi-stage query should parse successfully");
    assertEquals(body.getSqlType(), "DQL");
    Assert.assertNull(body.getErrorMessage());
  }

  @Test
  public void testValidateSqlSyntaxWithInvalidSql() throws Exception {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    String requestJson = "{\"sql\": \"SELECT FROM WHERE\"}";
    Response response = _pinotClientRequest.validateSqlSyntax(requestJson, request, null);

    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode(),
        "Invalid SQL should still return HTTP 200 with valid=false in body");
    SqlSyntaxValidationResponse body = (SqlSyntaxValidationResponse) response.getEntity();
    assertFalse(body.isValid(), "Unparseable query should report valid=false");
    Assert.assertNull(body.getSqlType());
    Assert.assertNotNull(body.getErrorMessage(), "Failed validation should include an error message");
  }

  @Test
  public void testValidateSqlSyntaxMissingSqlField() throws Exception {
    Request request = mock(Request.class);
    when(request.getRequestURL()).thenReturn(new StringBuilder());

    String requestJson = "{\"notSql\": \"SELECT * FROM myTable\"}";
    Response response = _pinotClientRequest.validateSqlSyntax(requestJson, request, null);

    assertEquals(response.getStatus(), Response.Status.BAD_REQUEST.getStatusCode(),
        "Payload missing the 'sql' field should return BAD_REQUEST");
  }

  @Test
  public void testQueryResponseSizeMetric()
      throws Exception {
    // Create a broker response with some result data
    BrokerResponseNative brokerResponse = new BrokerResponseNative();
    DataSchema dataSchema = new DataSchema(new String[]{"col1", "col2"},
        new DataSchema.ColumnDataType[]{DataSchema.ColumnDataType.STRING, DataSchema.ColumnDataType.INT});
    List<Object[]> rows = new ArrayList<>();
    rows.add(new Object[]{"value1", 100});
    rows.add(new Object[]{"value2", 200});
    brokerResponse.setResultTable(new ResultTable(dataSchema, rows));

    // Get the response
    Response response = PinotClientRequest.getPinotQueryResponse(brokerResponse, _httpHeaders, _brokerMetrics);
    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());

    // Write the response to capture the size
    StreamingOutput streamingOutput = (StreamingOutput) response.getEntity();
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    streamingOutput.write(outputStream);

    // Verify the metric was recorded with the correct size
    long expectedSize = outputStream.size();
    Assert.assertTrue(expectedSize > 0, "Response size should be greater than 0");

    // Verify addMeteredGlobalValue was called with QUERY_RESPONSE_SIZE_BYTES and the correct size
    ArgumentCaptor<Long> sizeCaptor = ArgumentCaptor.forClass(Long.class);
    verify(_brokerMetrics).addMeteredGlobalValue(eq(BrokerMeter.QUERY_RESPONSE_SIZE_BYTES), sizeCaptor.capture());
    assertEquals(sizeCaptor.getValue().longValue(), expectedSize,
        "Metric should record the actual response size in bytes");
  }
  @Test
  public void testValidateQueryCompilationApiSuccess() {
    SqlCompilationValidationResponse singleStageResponse =
        validateQueryCompilation("SELECT * FROM myTable", null, null, false);
    assertSuccessfulValidation(singleStageResponse, "SELECT * FROM myTable");

    SqlCompilationValidationResponse multiStageResponse =
        validateQueryCompilation("SET useMultistageEngine=true; SELECT 1", null, null, false);
    assertSuccessfulValidation(multiStageResponse, "SET useMultistageEngine=true; SELECT 1");
  }

  @Test
  public void testValidateQueryCompilationApiError() {
    SqlCompilationValidationResponse invalidSqlResponse =
        validateQueryCompilation("SELECT FROM WHERE", null, null, false);
    assertFailedValidation(invalidSqlResponse, QueryErrorCode.SQL_PARSING, "SELECT FROM WHERE");

    SqlCompilationValidationResponse missingTableResponse =
        validateQueryCompilation("SET useMultistageEngine=true; SELECT COUNT(*) FROM missingTable", null, null,
            false);
    assertFailedValidation(missingTableResponse, QueryErrorCode.TABLE_DOES_NOT_EXIST,
        "SET useMultistageEngine=true; SELECT COUNT(*) FROM missingTable");
  }

  @Test
  public void testValidateQueryCompilationApiWithStaticTable() {
    List<TableConfig> tableConfigs =
        List.of(new TableConfigBuilder(TableType.OFFLINE).setTableName("staticTableTest").build());
    List<Schema> schemas = List.of(new Schema.SchemaBuilder().setSchemaName("staticTableTest")
        .addSingleValueDimension("event_id", DataType.STRING)
        .addMetric("metric_col", DataType.LONG)
        .build());

    SqlCompilationValidationResponse successfulResponse =
        validateQueryCompilation("SET useMultistageEngine=true; SELECT event_id FROM staticTableTest", tableConfigs,
            schemas, false);
    assertSuccessfulValidation(successfulResponse,
        "SET useMultistageEngine=true; SELECT event_id FROM staticTableTest");

    SqlCompilationValidationResponse invalidColumnResponse =
        validateQueryCompilation("SET useMultistageEngine=true; SELECT missing_column FROM staticTableTest",
            tableConfigs, schemas, false);
    assertFailedValidation(invalidColumnResponse, QueryErrorCode.QUERY_VALIDATION,
        "SET useMultistageEngine=true; SELECT missing_column FROM staticTableTest");
  }

  @Test
  public void testValidateQueryCompilationApiFallsBackToLiveTableCache() {
    String tableName = "liveTableTest";
    Schema schema = new Schema.SchemaBuilder().setSchemaName(tableName)
        .addSingleValueDimension("event_id", DataType.STRING)
        .build();
    mockLiveOfflineTableCache(tableName, schema);

    SqlCompilationValidationResponse response = validateQueryCompilation(
        createQueryNode("SELECT event_id FROM liveTableTest", "useMultistageEngine=true"), null, null, false);

    assertSuccessfulValidation(response, "SELECT event_id FROM liveTableTest");
  }

  @Test
  public void testValidateQueryCompilationRequiresUnrestrictedReadAccess() {
    BasicAuthAccessControlFactory factory = new BasicAuthAccessControlFactory();
    factory.init(new PinotConfiguration(Map.of(
        "principals", "reader,restricted,writer",
        "principals.reader.password", "secret",
        "principals.reader.permissions", "read",
        "principals.restricted.password", "secret",
        "principals.restricted.permissions", "read",
        "principals.restricted.tables", "otherTable",
        "principals.writer.password", "secret",
        "principals.writer.permissions", "update")));
    when(_accessControlFactory.create()).thenReturn(factory.create());
    String sql = "SET useMultistageEngine=true; SELECT id FROM myTable";
    SqlCompilationValidationRequest request = new SqlCompilationValidationRequest(
        List.of(createQueryNode(sql)), null, null, null, false);
    expectThrows(NotAuthorizedException.class, () -> _pinotClientRequest.validateQueryCompilation(
        request, mockRequest("Accept", "application/json"), _httpHeaders));
    for (String user : List.of("restricted", "writer")) {
      Request denied = mockRequest(AccessControlFactory.HEADER_AUTHORIZATION,
          BasicAuthTokenUtils.toBasicAuthToken(user, "secret"));
      expectThrows(ForbiddenException.class, () -> _pinotClientRequest.validateQueryCompilation(
          request, denied, _httpHeaders));
    }
    verifyNoInteractions(_tableCache, _multiStageHandler);

    mockLiveOfflineTableCache("myTable", new Schema.SchemaBuilder().setSchemaName("myTable")
        .addSingleValueDimension("id", DataType.INT).build());
    Request reader = mockRequest(AccessControlFactory.HEADER_AUTHORIZATION,
        BasicAuthTokenUtils.toBasicAuthToken("reader", "secret"));
    assertSuccessfulValidation(getOnlyResponse(
        _pinotClientRequest.validateQueryCompilation(request, reader, _httpHeaders)), sql);
  }

  @Test
  public void testValidateQueryCompilationRequiresBothClusterReads() {
    List<ObjectNode> queries = List.of(createQueryNode("SET useMultistageEngine=true; SELECT id FROM myTable"));
    List<TableConfig> configs = List.of(new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable").build());
    List<Schema> schemas = List.of(new Schema.SchemaBuilder().setSchemaName("myTable")
        .addSingleValueDimension("id", DataType.INT).build());
    for (String denied : List.of(Actions.Cluster.GET_SCHEMA, Actions.Cluster.GET_TABLE_CONFIG)) {
      when(_accessControlFactory.create()).thenReturn(new RecordingAccessControl(null, denied));
      for (SqlCompilationValidationRequest request : List.of(
          new SqlCompilationValidationRequest(queries, null, null, null, false),
          new SqlCompilationValidationRequest(queries, configs, schemas, null, false))) {
        expectThrows(ForbiddenException.class,
            () -> _pinotClientRequest.validateQueryCompilation(request, mockRequest(), _httpHeaders));
      }
    }
    verifyNoInteractions(_tableCache, _multiStageHandler);
  }

  @Test
  public void testValidateQueryCompilationDoesNotFillStaticCatalogFromLiveMetadata() {
    RecordingAccessControl accessControl = new RecordingAccessControl();
    when(_accessControlFactory.create()).thenReturn(accessControl);
    List<TableConfig> configs =
        List.of(new TableConfigBuilder(TableType.OFFLINE).setTableName("providedTable").build());
    List<Schema> schemas = List.of(new Schema.SchemaBuilder().setSchemaName("providedTable")
        .addSingleValueDimension("id", DataType.INT).build());
    String supplied = "SET useMultistageEngine=true; SELECT id FROM providedTable";
    String missing = "SET useMultistageEngine=true; SELECT a.id FROM providedTable a JOIN anotherTable b "
        + "ON a.id = b.id";
    SqlCompilationValidationRequest request = new SqlCompilationValidationRequest(
        List.of(createQueryNode(supplied), createQueryNode(missing)), configs, schemas, null, false);
    List<SqlCompilationValidationResponse> results =
        _pinotClientRequest.validateQueryCompilation(request, mockRequest(), _httpHeaders);
    assertEquals(accessControl._checks, List.of("broker", "tables []", Actions.Cluster.GET_SCHEMA + " CLUSTER null",
        Actions.Cluster.GET_TABLE_CONFIG + " CLUSTER null"));
    assertSuccessfulValidation(results.get(0), supplied);
    assertFailedValidation(results.get(1), QueryErrorCode.TABLE_DOES_NOT_EXIST, missing);
    verifyNoInteractions(_tableCache);
  }

  @Test
  public void testValidateQueryCompilationApiWithIgnoreCaseOption() {
    List<TableConfig> tableConfigs =
        List.of(new TableConfigBuilder(TableType.OFFLINE).setTableName("StaticTableTest").build());
    List<Schema> schemas = List.of(new Schema.SchemaBuilder().setSchemaName("StaticTableTest")
        .addSingleValueDimension("event_id", DataType.STRING)
        .build());

    SqlCompilationValidationResponse caseSensitiveResponse =
        validateQueryCompilation("SET useMultistageEngine=true; SELECT event_id FROM statictabletest", tableConfigs,
            schemas, false);
    assertFailedValidation(caseSensitiveResponse, QueryErrorCode.QUERY_VALIDATION,
        "SET useMultistageEngine=true; SELECT event_id FROM statictabletest");

    SqlCompilationValidationResponse ignoreCaseResponse =
        validateQueryCompilation("SET useMultistageEngine=true; SELECT event_id FROM statictabletest", tableConfigs,
            schemas, true);
    assertSuccessfulValidation(ignoreCaseResponse,
        "SET useMultistageEngine=true; SELECT event_id FROM statictabletest");
  }

  @Test
  public void testValidateQueryCompilationApiBatch() {
    List<SqlCompilationValidationResponse> responses = validateQueryCompilation(List.of(
        createQueryNode("SELECT * FROM myTable"),
        createQueryNode("SELECT FROM WHERE"),
        createQueryNode("SET useMultistageEngine=true; SELECT COUNT(*) FROM missingTable")), null, null, false);
    assertEquals(responses.size(), 3);
    assertSuccessfulValidation(responses.get(0), "SELECT * FROM myTable");
    assertFailedValidation(responses.get(1), QueryErrorCode.SQL_PARSING, "SELECT FROM WHERE");
    assertFailedValidation(responses.get(2), QueryErrorCode.TABLE_DOES_NOT_EXIST,
        "SET useMultistageEngine=true; SELECT COUNT(*) FROM missingTable");
  }

  @Test
  public void testValidateQueryCompilationApiRejectsEmptyBatch() {
    List<SqlCompilationValidationResponse> responses = _pinotClientRequest.validateQueryCompilation(
        new SqlCompilationValidationRequest(List.of(), null, null, null, false), mockRequest(), _httpHeaders);
    assertEquals(responses.size(), 1);
    SqlCompilationValidationResponse response = responses.get(0);
    assertFailedValidation(response, QueryErrorCode.JSON_PARSING, null);
    assertTrue(response.getErrorMessage().contains("non-empty 'queries'"));
  }

  @Test
  public void testValidateQueryCompilationApiMissingSql() {
    ObjectNode queryNode = JsonUtils.newObjectNode();
    SqlCompilationValidationResponse response = getOnlyResponse(_pinotClientRequest.validateQueryCompilation(
        new SqlCompilationValidationRequest(List.of(queryNode), null, null, null, false), mockRequest(), _httpHeaders));
    assertFalse(response.isCompiledSuccessfully());
    assertNotNull(response.getErrorMessage());
    assertTrue(response.getErrorMessage().contains("include string field 'sql'"));
    assertNull(response.getSql());
    response = getOnlyResponse(_pinotClientRequest.validateQueryCompilation(
        new SqlCompilationValidationRequest(null, null, null, null, false), mockRequest(), _httpHeaders));
    assertFalse(response.isCompiledSuccessfully());
    assertEquals(response.getErrorCode(), QueryErrorCode.JSON_PARSING);
    assertNull(response.getSql());
  }

  private SqlCompilationValidationResponse validateQueryCompilation(String sql,
      List<TableConfig> tableConfigs, List<Schema> schemas, boolean ignoreCase) {
    return validateQueryCompilation(createQueryNode(sql), tableConfigs, schemas, ignoreCase);
  }

  private SqlCompilationValidationResponse validateQueryCompilation(ObjectNode queryNode,
      List<TableConfig> tableConfigs, List<Schema> schemas, boolean ignoreCase) {
    return getOnlyResponse(validateQueryCompilation(List.of(queryNode), tableConfigs, schemas, ignoreCase));
  }

  private List<SqlCompilationValidationResponse> validateQueryCompilation(List<ObjectNode> queries,
      List<TableConfig> tableConfigs, List<Schema> schemas, boolean ignoreCase) {
    return _pinotClientRequest.validateQueryCompilation(
        new SqlCompilationValidationRequest(queries, tableConfigs, schemas, null, ignoreCase), mockRequest(),
        _httpHeaders);
  }

  private static SqlCompilationValidationResponse getOnlyResponse(List<SqlCompilationValidationResponse> responses) {
    assertEquals(responses.size(), 1, "Single-query validation should return a singleton response list");
    return responses.get(0);
  }

  private static ObjectNode createQueryNode(String sql) {
    ObjectNode queryNode = JsonUtils.newObjectNode();
    queryNode.put("sql", sql);
    return queryNode;
  }

  private static ObjectNode createQueryNode(String sql, String queryOptions) {
    ObjectNode queryNode = createQueryNode(sql);
    queryNode.put(CommonConstants.Broker.Request.QUERY_OPTIONS, queryOptions);
    return queryNode;
  }

  private void mockLiveOfflineTableCache(String rawTableName, Schema schema) {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(rawTableName).build();
    Map<String, String> tableNameMap = new HashMap<>();
    tableNameMap.put(rawTableName, rawTableName);
    tableNameMap.put(tableConfig.getTableName(), tableConfig.getTableName());
    when(_tableCache.getTableNameMap()).thenReturn(tableNameMap);
    when(_tableCache.getActualTableName(rawTableName)).thenReturn(rawTableName);
    when(_tableCache.getSchema(rawTableName)).thenReturn(schema);
    when(_tableCache.getTableConfig(tableConfig.getTableName())).thenReturn(tableConfig);
  }

  private static void assertSuccessfulValidation(SqlCompilationValidationResponse response, String expectedSql) {
    assertTrue(response.isCompiledSuccessfully(), "Query should compile successfully");
    assertNull(response.getErrorCode(), "Error code should be null for successful validation");
    assertNull(response.getErrorMessage(), "Error message should be null for successful validation");
    assertEquals(response.getSql(), expectedSql);
  }

  private static void assertFailedValidation(SqlCompilationValidationResponse response,
      QueryErrorCode expectedErrorCode, String expectedSql) {
    assertFalse(response.isCompiledSuccessfully(), "Query should fail validation");
    assertEquals(response.getErrorCode(), expectedErrorCode);
    assertNotNull(response.getErrorMessage(), "Failed validation should include an error message");
    assertEquals(response.getSql(), expectedSql);
  }
}
