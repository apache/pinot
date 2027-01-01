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
package org.apache.pinot.controller.api.resources;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import javax.ws.rs.NotAuthorizedException;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MultivaluedHashMap;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.config.provider.StaticTableCache;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.config.QueryOptionsUtils.SqlOptionsMode;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.access.AccessControl;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.access.BasicAuthAccessControlFactory;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.core.query.executor.sql.SqlQueryExecutor;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.PhysicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.sql.parsers.dml.DataManipulationStatement;
import org.apache.pinot.sql.parsers.dml.DataManipulationStatementParser;
import org.apache.pinot.sql.parsers.dml.DeleteStatement;
import org.apache.pinot.tsdb.planner.TimeSeriesQueryEnvironment;
import org.apache.pinot.tsdb.spi.TimeSeriesLogicalPlanResult;
import org.apache.pinot.tsdb.spi.TimeSeriesLogicalPlanner;
import org.glassfish.grizzly.http.server.Request;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.MockitoAnnotations;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class PinotQueryResourceTest {
  private static final Map<String, String> REQUEST_HEADERS = Map.of("Authorization", "Basic abc");
  private static final String REMOTE_ADDR = "127.0.0.1";
  // The config keys of the controller's basic auth, see BasicAuthAccessControlFactory
  private static final String BASIC_AUTH_PRINCIPALS_PREFIX = "controller.admin.access.control.principals";
  private static final String BASIC_AUTH_PRINCIPAL = "deleter";
  private static final String BASIC_AUTH_PASSWORD = "deleterPassword";

  @Mock
  PinotHelixResourceManager _resourceManager;
  @Mock
  TableCache _tableCache;
  @Mock
  Schema _schema;
  @Mock
  AccessControlFactory _accessControlFactory;
  @Mock
  ControllerConf _controllerConf;
  @Mock
  SqlQueryExecutor _sqlQueryExecutor;
  @InjectMocks
  PinotQueryResource _pinotQueryResource;

  @BeforeMethod
  public void setup() {
    MockitoAnnotations.openMocks(this);
    when(_tableCache.getActualTableName(any())).then(AdditionalAnswers.returnsFirstArg());
    when(_resourceManager.getTableCache()).thenReturn(_tableCache);
    when(_tableCache.getSchema(any())).thenReturn(_schema);
  }

  @Test
  public void testV2QueryOnV1() {
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql("WITH tmp AS (SELECT * FROM a) SELECT * FROM tmp", null, null, null)
    );
    Assert.assertTrue(response.contains(String.valueOf(QueryErrorCode.SQL_PARSING.getId())));
    Assert.assertTrue(response.contains("retry the query using the multi-stage query engine"));
  }

  @Test
  public void testInvalidQuery() {
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql("INVALID QUERY", null, null, null)
    );
    Assert.assertTrue(response.contains(String.valueOf(QueryErrorCode.SQL_PARSING.getId())));
    Assert.assertFalse(response.contains("retry the query using the multi-stage query engine"));
  }

  @Test
  public void testDdlOnQueryEndpointReturnsValidationError() {
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql("CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE", null, null, null)
    );
    Assert.assertTrue(response.contains(String.valueOf(QueryErrorCode.QUERY_VALIDATION.getId())));
    Assert.assertTrue(response.contains("/sql/ddl"));
  }

  @Test
  public void testDeleteOnGetQueryEndpointReturnsParsingError() {
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql("DELETE FROM t WHERE a = 1", null, null, null));
    // The error code of the broker for a statement that is not a query on its GET endpoint
    assertTrue(response.contains(String.valueOf(QueryErrorCode.SQL_PARSING.getId())), response);
    assertTrue(response.contains("GET /sql only supports DQL; use POST /sql instead"), response);
    verify(_sqlQueryExecutor, never()).executeDMLStatement(any(), any());
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
    verify(_accessControlFactory, never()).create();
  }

  @Test
  public void testInsertOnGetQueryEndpointReturnsParsingError() {
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql("INSERT INTO t FROM FILE 'file:///tmp/data'", null, null, null));
    assertTrue(response.contains(String.valueOf(QueryErrorCode.SQL_PARSING.getId())), response);
    assertTrue(response.contains("GET /sql only supports DQL; use POST /sql instead"), response);
    verify(_sqlQueryExecutor, never()).executeDMLStatement(any(), any());
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteIsExecutedOnTheAuthorizedTable() {
    RecordingAccessControl accessControl = allowEveryCheck();
    // Table names are case-insensitive: the DELETE is authorized and executed on the table as it is defined
    when(_tableCache.isIgnoreCase()).thenReturn(true);
    when(_tableCache.getActualTableName("db1.T")).thenReturn("db1.t");

    String response = postSql("DELETE FROM T WHERE a = 1", "db1");

    assertFalse(response.contains("errorCode"), response);
    // The WHERE clause requires READ and QUERY. Deleting rows also requires DELETE and DELETE_ROWS.
    // A cluster-wide check would deny a principal scoped to the table.
    assertEquals(accessControl._checks, List.of("READ db1.t", Actions.Table.QUERY + " TABLE db1.t", "DELETE db1.t",
        Actions.Table.DELETE_ROWS + " TABLE db1.t"));
    DeleteStatement statement = executedDelete();
    assertEquals(statement.getTableName(), "db1.t");
    assertEquals(statement.getPredicate(), "a = 1");
    verify(_sqlQueryExecutor, never()).executeDMLStatement(any(), any());
  }

  @Test
  public void testDeleteFromATableWithATypeIsAuthorizedOnItsRawNameThenOnItsTypedName() {
    RecordingAccessControl accessControl = allowEveryCheck();

    postSql("DELETE FROM t_OFFLINE WHERE a = 1", null);

    // On the raw name like the table APIs of the controller, then the fine-grained actions on the typed name as the
    // broker checks them, while the executor deletes from the table named by the statement
    assertEquals(accessControl._checks, List.of("READ t", Actions.Table.QUERY + " TABLE t", "DELETE t",
        Actions.Table.DELETE_ROWS + " TABLE t", Actions.Table.QUERY + " TABLE t_OFFLINE",
        Actions.Table.DELETE_ROWS + " TABLE t_OFFLINE"));
    assertEquals(executedDelete().getTableName(), "t_OFFLINE");
  }

  @DataProvider
  public Object[][] typedNameChecks() {
    List<String> checks = List.of("READ t", Actions.Table.QUERY + " TABLE t", "DELETE t",
        Actions.Table.DELETE_ROWS + " TABLE t", Actions.Table.QUERY + " TABLE t_OFFLINE",
        Actions.Table.DELETE_ROWS + " TABLE t_OFFLINE");
    return new Object[][]{
        {Actions.Table.QUERY + " TABLE t_OFFLINE", checks.subList(0, 5)},
        {Actions.Table.DELETE_ROWS + " TABLE t_OFFLINE", checks}
    };
  }

  @Test(dataProvider = "typedNameChecks")
  public void testDeleteFromATableWithATypeIsDeniedByAFineGrainedRuleOnItsTypedNameAlone(String deniedCheck,
      List<String> expectedChecks) {
    // Every check on the raw name passes: a rule keyed on the typed name, which the broker consults, denies here too
    RecordingAccessControl accessControl = new RecordingAccessControl(deniedCheck);
    when(_accessControlFactory.create()).thenReturn(accessControl);

    String response = postSql("DELETE FROM t_OFFLINE WHERE a = 1", null);

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    assertTrue(response.contains("Permission denied to delete rows from table: t_OFFLINE"), response);
    assertEquals(accessControl._checks, expectedChecks);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @DataProvider
  public Object[][] deleteChecks() {
    List<String> checks = List.of("READ t", Actions.Table.QUERY + " TABLE t", "DELETE t",
        Actions.Table.DELETE_ROWS + " TABLE t");
    String deniedOnTable = "Permission denied to delete rows from table: t";
    return new Object[][]{
        {"READ t", checks.subList(0, 1), deniedOnTable},
        {Actions.Table.QUERY + " TABLE t", checks.subList(0, 2), deniedOnTable},
        {"DELETE t", checks.subList(0, 3), deniedOnTable},
        {Actions.Table.DELETE_ROWS + " TABLE t", checks, deniedOnTable}
    };
  }

  @Test(dataProvider = "deleteChecks")
  public void testDeleteIsDeniedByEachCheck(String deniedCheck, List<String> expectedChecks, String expectedMessage) {
    RecordingAccessControl accessControl = new RecordingAccessControl(deniedCheck);
    when(_accessControlFactory.create()).thenReturn(accessControl);

    String response = postSql("DELETE FROM t WHERE a = 1", null);

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    assertTrue(response.contains(expectedMessage), response);
    assertEquals(accessControl._checks, expectedChecks);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteWithoutWhereClauseIsAParsingError() {
    allowEveryCheck();

    String response = postSql("DELETE FROM t", null);

    assertTrue(response.contains(String.valueOf(QueryErrorCode.SQL_PARSING.getId())), response);
    assertTrue(response.contains("requires a WHERE clause"), response);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
    verify(_sqlQueryExecutor, never()).executeDMLStatement(any(), any());
  }

  @Test
  public void testDeleteWithAConflictingDatabaseHeaderIsAValidationError() {
    allowEveryCheck();

    String response = postSql("DELETE FROM db1.t WHERE a = 1", "db2");

    assertTrue(response.contains(String.valueOf(QueryErrorCode.QUERY_VALIDATION.getId())), response);
    assertTrue(response.contains("does not match database name 'db2'"), response);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteFromALogicalTableIsAValidationErrorAfterAuthorization() {
    RecordingAccessControl accessControl = allowEveryCheck();
    when(_tableCache.getActualTableName("lt")).thenReturn(null);
    when(_tableCache.getActualLogicalTableName("lt")).thenReturn("lt");

    String response = postSql("DELETE FROM lt WHERE a = 1", null);

    assertTrue(response.contains(String.valueOf(QueryErrorCode.QUERY_VALIDATION.getId())), response);
    assertTrue(response.contains("DELETE does not support logical tables: lt"), response);
    // Rejected only once the caller is authorized on the name, like an unknown table, so that the names of the
    // logical tables are not leaked to a caller who is not authorized for them
    assertEquals(accessControl._checks, List.of("READ lt", Actions.Table.QUERY + " TABLE lt", "DELETE lt",
        Actions.Table.DELETE_ROWS + " TABLE lt"));
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteFromALogicalTableDoesNotLeakItToAnUnauthorizedCaller() {
    RecordingAccessControl accessControl = new RecordingAccessControl(Actions.Table.DELETE_ROWS + " TABLE lt");
    when(_accessControlFactory.create()).thenReturn(accessControl);
    when(_tableCache.getActualTableName("lt")).thenReturn(null);
    when(_tableCache.getActualLogicalTableName("lt")).thenReturn("lt");

    String response = postSql("DELETE FROM lt WHERE a = 1", null);

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    assertFalse(response.contains("logical"), response);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteDenialNamesTheTableAsWritten() {
    // The cache resolves the name to the case the table is defined with: the checks run on that name, while the
    // denial names the table as written, so that it does not reveal that the table exists
    RecordingAccessControl accessControl = new RecordingAccessControl("DELETE SecretTable");
    when(_accessControlFactory.create()).thenReturn(accessControl);
    when(_tableCache.isIgnoreCase()).thenReturn(true);
    when(_tableCache.getActualTableName("secrettable")).thenReturn("SecretTable");

    String response = postSql("DELETE FROM secrettable WHERE a = 1", null);

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    assertTrue(response.contains("Permission denied to delete rows from table: secrettable"), response);
    assertFalse(response.contains("SecretTable"), response);
    assertEquals(accessControl._checks, List.of("READ SecretTable", Actions.Table.QUERY + " TABLE SecretTable",
        "DELETE SecretTable"));
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteFromAnUnknownTableNamesItAsWritten() {
    allowEveryCheck();
    when(_tableCache.getActualTableName("db1.unknown")).thenReturn(null);

    String response = postSql("DELETE FROM unknown WHERE a = 1", "db1");

    // The name as written, not the one qualified with the database of the request
    assertTrue(response.contains(String.valueOf(QueryErrorCode.TABLE_DOES_NOT_EXIST.getId())), response);
    assertTrue(response.contains("Table does not exist: unknown"), response);
    assertFalse(response.contains("db1.unknown"), response);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test(dataProvider = "legacyOptionModes")
  public void testDeleteWithLegacyOptionsFollowsTheClusterLegacySyntaxMode(SqlOptionsMode mode, String expectedError) {
    // The controller registers the legacy-syntax-mode-only query option config listener, so the cluster mode applies
    // to the DML it executes
    allowEveryCheck();
    SqlOptionsMode previousMode = QueryOptionsUtils.getLegacyOptionSyntaxMode();
    QueryOptionsUtils.setLegacyOptionSyntaxMode(mode);
    try {
      String response = postSql("DELETE FROM t WHERE a = 1 OPTION(dryRun=false)", null);
      assertTrue(response.contains(expectedError), response);
      verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
    } finally {
      QueryOptionsUtils.setLegacyOptionSyntaxMode(previousMode);
    }
  }

  @DataProvider(name = "legacyOptionModes")
  public Object[][] legacyOptionModes() {
    return new Object[][]{
        {SqlOptionsMode.REJECT, "Legacy OPTION(...) query options are not allowed on this cluster"},
        {SqlOptionsMode.IGNORE, "Legacy OPTION(...) options are ignored on this cluster"}
    };
  }

  @Test
  public void testDeleteFromAnUnknownTableFailsAfterAuthorization() {
    RecordingAccessControl accessControl = allowEveryCheck();
    when(_tableCache.getActualTableName("unknown")).thenReturn(null);

    String response = postSql("DELETE FROM unknown WHERE a = 1", null);

    // Fails closed as the query path does, rather than handing a table the cluster does not know to the executor
    assertTrue(response.contains(String.valueOf(QueryErrorCode.TABLE_DOES_NOT_EXIST.getId())), response);
    assertTrue(response.contains("Table does not exist: unknown"), response);
    // Authorized first, with the name as written since the cache does not know its case
    assertEquals(accessControl._checks, List.of("READ unknown", Actions.Table.QUERY + " TABLE unknown",
        "DELETE unknown", Actions.Table.DELETE_ROWS + " TABLE unknown"));
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteFromAnUnknownTableDoesNotLeakItsExistenceToAnUnauthorizedCaller() {
    RecordingAccessControl accessControl = new RecordingAccessControl(Actions.Table.DELETE_ROWS + " TABLE unknown");
    when(_accessControlFactory.create()).thenReturn(accessControl);
    when(_tableCache.getActualTableName("unknown")).thenReturn(null);

    String response = postSql("DELETE FROM unknown WHERE a = 1", null);

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    assertFalse(response.contains("does not exist"), response);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testDeleteWithTheMseOptionReachesTheExecutor() {
    allowEveryCheck();

    // The mocked controller conf reports the multi-stage engine as disabled, which only queries care about: a DELETE
    // passes its options through to the executor
    String response = postSql("SET useMultistageEngine = 'true'; DELETE FROM t WHERE a = 1", null);

    assertFalse(response.contains("errorCode"), response);
    DeleteStatement statement = executedDelete();
    assertEquals(statement.getTableName(), "t");
    assertEquals(statement.getOptions().get(CommonConstants.Broker.Request.QueryOptionKey.USE_MULTISTAGE_ENGINE),
        "true");
  }

  @Test
  public void testDeleteExecutorExceptionIsMappedToAnErrorResponse() {
    allowEveryCheck();
    when(_sqlQueryExecutor.executeStatement(any(), any())).thenThrow(new RuntimeException("executor failed"));

    // The executor runs before the response streams, so the exception is mapped like the other query errors rather
    // than escaping from the StreamingOutput as an HTTP 500
    String response = postSql("DELETE FROM t WHERE a = 1", null);

    assertTrue(response.contains(String.valueOf(QueryErrorCode.INTERNAL.getId())), response);
    assertTrue(response.contains("executor failed"), response);
  }

  @DataProvider
  public Object[][] clientHeaders() {
    return new Object[][]{
        // The addresses of X-Forwarded-For are joined with ';', the value the broker logs under client
        {"203.0.113.7, 10.0.0.1", null, "203.0.113.7; 10.0.0.1"},
        {"203.0.113.7, 10.0.0.1", "10.0.0.2", "203.0.113.7; 10.0.0.1"},
        {null, "10.0.0.2", "10.0.0.2"},
        {null, null, CommonConstants.UNKNOWN}
    };
  }

  @Test(dataProvider = "clientHeaders")
  public void testDeleteLogMessageLogsTheForwardedClientThenTheRemoteAddress(@Nullable String forwardedFor,
      @Nullable String realIp, String expectedClient) {
    SqlNodeAndOptions sqlNodeAndOptions = parse("DELETE FROM myTable WHERE a = 1", null);
    DeleteStatement statement = resolvedDelete(sqlNodeAndOptions);

    String message = PinotQueryResource.deleteLogMessage(statement, sqlNodeAndOptions,
        headersWithClient(forwardedFor, realIp), mockRequest());

    // The client a proxy reports, as the broker logs it under the same field (unknown without a header, as the
    // broker logs by default), then the remote address of the request, which the caller cannot forge
    assertEquals(message, "Executing DELETE on table: myTable, predicate: DELETE FROM `myTable` WHERE `a` = ?, "
        + "options: [], client: " + expectedClient + ", remote: " + REMOTE_ADDR);
  }

  @Test
  public void testDeleteLogMessageWithoutARequestLogsAnUnknownRemoteAddress() {
    SqlNodeAndOptions sqlNodeAndOptions = parse("DELETE FROM myTable WHERE a = 1", null);
    DeleteStatement statement = resolvedDelete(sqlNodeAndOptions);

    String message = PinotQueryResource.deleteLogMessage(statement, sqlNodeAndOptions,
        headersWithClient("203.0.113.7", null), null);

    assertEquals(message, "Executing DELETE on table: myTable, predicate: DELETE FROM `myTable` WHERE `a` = ?, "
        + "options: [], client: 203.0.113.7, remote: " + CommonConstants.UNKNOWN);
  }

  @Test
  public void testDeleteLogMessageNeverLogsTheLiteralsOfThePredicate() {
    // The controller cannot read the redaction mode of the brokers, and the literals are the very values a
    // privacy-driven delete removes: the fingerprint of the statement is logged whatever the brokers log
    SqlNodeAndOptions sqlNodeAndOptions = parse("DELETE FROM myTable WHERE email = 'alice@example.com'", null);
    DeleteStatement statement = resolvedDelete(sqlNodeAndOptions);

    String message = PinotQueryResource.deleteLogMessage(statement, sqlNodeAndOptions, headersWithClient(null, null),
        mockRequest());

    assertEquals(message, "Executing DELETE on table: myTable, predicate: DELETE FROM `myTable` WHERE `email` = ?, "
        + "options: [], client: " + CommonConstants.UNKNOWN + ", remote: " + REMOTE_ADDR);
    assertFalse(message.contains("alice"), message);
  }

  @Test
  public void testDeleteLogMessageRedactsAStatementItCannotFingerprint() {
    SqlNodeAndOptions sqlNodeAndOptions = parse("DELETE FROM myTable WHERE email = 'alice@example.com'", null);
    DeleteStatement statement = resolvedDelete(sqlNodeAndOptions);
    SqlNodeAndOptions failing = mock(SqlNodeAndOptions.class);
    when(failing.getSqlNode()).thenThrow(new RuntimeException("cannot fingerprint"));

    String message = PinotQueryResource.deleteLogMessage(statement, failing, headersWithClient(null, null),
        mockRequest());

    // Fails closed: the predicate is not logged in place of the fingerprint
    assertEquals(message, "Executing DELETE on table: myTable, predicate: REDACTED, options: [], client: "
        + CommonConstants.UNKNOWN + ", remote: " + REMOTE_ADDR);
    assertFalse(message.contains("alice"), message);
  }

  @Test
  public void testDeleteLogMessageIsASingleLine() {
    // A line ending in a key of the request options or in a proxy header is escaped, as in a query logged by the
    // broker, so that it cannot forge a log record; one in a string literal of the predicate is fingerprinted away
    SqlNodeAndOptions sqlNodeAndOptions = parse("DELETE FROM myTable WHERE col1 = 'a\nb'", "x\ny=1");
    DeleteStatement statement = resolvedDelete(sqlNodeAndOptions);

    String message = PinotQueryResource.deleteLogMessage(statement, sqlNodeAndOptions,
        headersWithClient("10.0.0.1,\r\n2026-10-10 INFO forged log record", null), mockRequest());

    assertEquals(message, "Executing DELETE on table: myTable, predicate: DELETE FROM `myTable` WHERE `col1` = ?, "
        + "options: [x\\ny], client: 10.0.0.1;\\r\\n2026-10-10 INFO forged log record, remote: " + REMOTE_ADDR);
    assertFalse(message.contains("\n") || message.contains("\r"), message);
  }

  @Test
  public void testInsertIntoFileIsNotAuthorizedAsADelete() {
    when(_sqlQueryExecutor.executeDMLStatement(any(), any())).thenReturn(new BrokerResponseNative());

    postSql("INSERT INTO t FROM FILE 'file:///tmp/data'", null);

    // Executed as before: the minion task API that runs it authorizes the caller with the request headers
    verify(_sqlQueryExecutor).executeDMLStatement(any(SqlNodeAndOptions.class), eq(REQUEST_HEADERS));
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
    verify(_accessControlFactory, never()).create();
  }

  @Test
  public void testUnauthenticatedDeleteIsUnauthorized() {
    unauthenticatedAccessControl();

    // Not turned into an error response, so that the caller gets HTTP 401 as for the other APIs
    expectThrows(NotAuthorizedException.class, () -> postSql("DELETE FROM t WHERE a = 1", null));
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testUnauthenticatedDeleteFromALogicalTableDoesNotLeakIt() {
    unauthenticatedAccessControl();
    when(_tableCache.getActualTableName("lt")).thenReturn(null);
    when(_tableCache.getActualLogicalTableName("lt")).thenReturn("lt");

    // The table is looked up before the first check, which is the one that authenticates the caller, but nothing
    // that depends on the lookup is observable before it: an unauthenticated caller gets HTTP 401 and no error
    // message, so the lookup that tells logical tables and unknown tables apart leaks nothing
    NotAuthorizedException exception =
        expectThrows(NotAuthorizedException.class, () -> postSql("DELETE FROM lt WHERE a = 1", null));
    assertEquals(exception.getResponse().getStatus(), Response.Status.UNAUTHORIZED.getStatusCode());
    assertFalse(String.valueOf(exception.getMessage()).contains("logical"), exception.getMessage());
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testTableScopedBasicAuthPrincipalDeletesFromItsTable() {
    // The cluster-wide check of basic auth denies every principal with a table allow-list, so a DELETE on the
    // controller must not run it: a principal allowed to read and delete on the table deletes from it, as it does
    // through a broker
    tableScopedBasicAuth("read,delete");
    when(_sqlQueryExecutor.executeStatement(any(), any())).thenReturn(new BrokerResponseNative());
    Map<String, String> headers = basicAuthHeaders(BASIC_AUTH_PASSWORD);

    String response = postSql("DELETE FROM t WHERE a = 1", null, headers);

    assertFalse(response.contains("errorCode"), response);
    assertEquals(executedDelete(headers).getTableName(), "t");
  }

  @Test
  public void testTableScopedBasicAuthPrincipalIsDeniedOnAnotherTable() {
    tableScopedBasicAuth("read,delete");

    String response = postSql("DELETE FROM u WHERE a = 1", null, basicAuthHeaders(BASIC_AUTH_PASSWORD));

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    assertTrue(response.contains("Permission denied to delete rows from table: u"), response);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testTableScopedBasicAuthPrincipalWithoutTheDeletePermissionIsDenied() {
    tableScopedBasicAuth("read");

    String response = postSql("DELETE FROM t WHERE a = 1", null, basicAuthHeaders(BASIC_AUTH_PASSWORD));

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    assertTrue(response.contains("Permission denied to delete rows from table: t"), response);
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testBasicAuthPrincipalWithAWrongPasswordIsUnauthorized() {
    tableScopedBasicAuth("read,delete");

    NotAuthorizedException exception = expectThrows(NotAuthorizedException.class,
        () -> postSql("DELETE FROM t WHERE a = 1", null, basicAuthHeaders("wrong")));

    assertEquals(exception.getResponse().getStatus(), Response.Status.UNAUTHORIZED.getStatusCode());
    verify(_sqlQueryExecutor, never()).executeStatement(any(), any());
  }

  @Test
  public void testValidateMultiStageQueryReportsAQueryThatDoesNotParseWithoutFailingTheRequest() {
    SqlOptionsMode previousMode = QueryOptionsUtils.getLegacyOptionSyntaxMode();
    QueryOptionsUtils.setLegacyOptionSyntaxMode(SqlOptionsMode.REJECT);
    try {
      PinotQueryResource.MultiStageQueryValidationRequest request =
          new PinotQueryResource.MultiStageQueryValidationRequest(null, null, null, null,
              List.of("SELECT * FROM a OPTION(timeoutMs=1000)", "SELECT * FROM a"), false);

      List<PinotQueryResource.MultiStageQueryValidationResponse> responses =
          _pinotQueryResource.validateMultiStageQuery(request, mock(HttpHeaders.class));

      // The query the cluster rejects at parse time is one failed entry, and the next query is still validated
      assertEquals(responses.size(), 2);
      PinotQueryResource.MultiStageQueryValidationResponse rejected = responses.get(0);
      assertFalse(rejected.isCompiledSuccessfully());
      assertEquals(rejected.getErrorCode(), QueryErrorCode.SQL_PARSING);
      assertTrue(rejected.getErrorMessage().contains("Legacy OPTION(...) query options are not allowed"),
          rejected.getErrorMessage());
      assertEquals(rejected.getSql(), "SELECT * FROM a OPTION(timeoutMs=1000)");
      assertEquals(responses.get(1).getSql(), "SELECT * FROM a");
    } finally {
      QueryOptionsUtils.setLegacyOptionSyntaxMode(previousMode);
    }
  }

  /// Stubs an access control that allows every check, and an executor that answers every DELETE, as a deployment
  /// that implements row deletion does.
  private RecordingAccessControl allowEveryCheck() {
    RecordingAccessControl accessControl = new RecordingAccessControl(null);
    when(_accessControlFactory.create()).thenReturn(accessControl);
    when(_sqlQueryExecutor.executeStatement(any(), any())).thenReturn(new BrokerResponseNative());
    return accessControl;
  }

  /// Stubs an access control that rejects every caller as unauthenticated, as basic auth does, whichever `hasAccess`
  /// overload is called.
  private void unauthenticatedAccessControl() {
    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.hasAccess(any(AccessType.class), any(), any())).thenThrow(new NotAuthorizedException("Basic"));
    when(accessControl.hasAccess(any(), any(AccessType.class), any(), any()))
        .thenThrow(new NotAuthorizedException("Basic"));
    when(_accessControlFactory.create()).thenReturn(accessControl);
  }

  /// Installs the controller's basic auth, as an operator configures it, with a single principal scoped to table `t`
  /// (`BASIC_AUTH_PRINCIPAL` with `BASIC_AUTH_PASSWORD`) and the given comma-separated permissions.
  private void tableScopedBasicAuth(String permissions) {
    tableScopedBasicAuth(permissions, "t");
  }

  /// Installs basic auth with the given comma-separated permissions and table grants.
  private void tableScopedBasicAuth(String permissions, String tables) {
    String principal = BASIC_AUTH_PRINCIPALS_PREFIX + "." + BASIC_AUTH_PRINCIPAL;
    BasicAuthAccessControlFactory factory = new BasicAuthAccessControlFactory();
    factory.init(new PinotConfiguration(Map.of(BASIC_AUTH_PRINCIPALS_PREFIX, BASIC_AUTH_PRINCIPAL,
        principal + ".password", BASIC_AUTH_PASSWORD, principal + ".tables", tables,
        principal + ".permissions", permissions)));
    when(_accessControlFactory.create()).thenReturn(factory.create());
  }

  /// Request headers carrying the basic auth token of `BASIC_AUTH_PRINCIPAL` with the given password.
  private static Map<String, String> basicAuthHeaders(String password) {
    return Map.of(HttpHeaders.AUTHORIZATION, BasicAuthTokenUtils.toBasicAuthToken(BASIC_AUTH_PRINCIPAL, password));
  }

  private String postSql(String sql, @Nullable String database) {
    return postSql(sql, database, REQUEST_HEADERS);
  }

  /// Posts the statement with the given request headers, which basic auth reads with `getRequestHeader` and the
  /// executor gets through `getRequestHeaders`.
  private String postSql(String sql, @Nullable String database, Map<String, String> headers) {
    MultivaluedHashMap<String, String> requestHeaders = new MultivaluedHashMap<>(headers);
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    when(httpHeaders.getRequestHeaders()).thenReturn(requestHeaders);
    when(httpHeaders.getRequestHeader(any())).then(invocation -> requestHeaders.get(invocation.<String>getArgument(0)));
    when(httpHeaders.getHeaderString(CommonConstants.DATABASE)).thenReturn(database);
    return streamingOutputToString(_pinotQueryResource.handlePostSql(
        JsonUtils.newObjectNode().put("sql", sql).toString(), httpHeaders, mockRequest()));
  }

  /// Mocks the request of a caller at `REMOTE_ADDR`.
  private static Request mockRequest() {
    Request request = mock(Request.class);
    when(request.getRemoteAddr()).thenReturn(REMOTE_ADDR);
    return request;
  }

  /// Parses the `DELETE` with the `queryOptions` of the request payload, if any, as the query endpoint does.
  private static SqlNodeAndOptions parse(String sql, @Nullable String queryOptions) {
    ObjectNode request = JsonUtils.newObjectNode();
    if (queryOptions != null) {
      request.put(CommonConstants.Broker.Request.QUERY_OPTIONS, queryOptions);
    }
    return RequestUtils.parseQuery(sql, request);
  }

  /// Resolves the table of the parsed `DELETE` with the table cache, as the query endpoint does.
  private DeleteStatement resolvedDelete(SqlNodeAndOptions sqlNodeAndOptions) {
    return ((DeleteStatement) DataManipulationStatementParser.parse(sqlNodeAndOptions)).resolveTableName(null,
        _tableCache);
  }

  /// Mocks the headers of a request with the given `X-Forwarded-For` and `X-Real-IP` values, `null` leaving a header
  /// unset.
  private static HttpHeaders headersWithClient(@Nullable String forwardedFor, @Nullable String realIp) {
    HttpHeaders httpHeaders = mock(HttpHeaders.class);
    when(httpHeaders.getHeaderString("X-Forwarded-For")).thenReturn(forwardedFor);
    when(httpHeaders.getHeaderString("X-Real-IP")).thenReturn(realIp);
    return httpHeaders;
  }

  /// Returns the `DELETE` handed to the executor, checking that the executor also gets the request headers, which the
  /// APIs it calls use to authorize the caller again.
  private DeleteStatement executedDelete() {
    return executedDelete(REQUEST_HEADERS);
  }

  /// Returns the `DELETE` handed to the executor along with the given request headers.
  private DeleteStatement executedDelete(Map<String, String> expectedHeaders) {
    ArgumentCaptor<DataManipulationStatement> captor = ArgumentCaptor.forClass(DataManipulationStatement.class);
    verify(_sqlQueryExecutor).executeStatement(captor.capture(), eq(expectedHeaders));
    DeleteStatement statement = (DeleteStatement) captor.getValue();
    assertTrue(statement.isResolved());
    return statement;
  }

  /// Access control that records its checks as `<access type> <table name>` and `<action> <target type> <target id>`,
  /// and denies the check it is given.
  private static class RecordingAccessControl implements AccessControl {
    private final List<String> _checks = new ArrayList<>();
    @Nullable
    private final String _deniedCheck;

    RecordingAccessControl(@Nullable String deniedCheck) {
      _deniedCheck = deniedCheck;
    }

    @Override
    public boolean hasAccess(@Nullable String tableName, AccessType accessType, HttpHeaders httpHeaders,
        String endpointUrl) {
      return check(accessType + " " + tableName);
    }

    @Override
    public boolean hasAccess(HttpHeaders httpHeaders, TargetType targetType, String targetId, String action) {
      return check(action + " " + targetType + " " + targetId);
    }

    private boolean check(String check) {
      _checks.add(check);
      return !check.equals(_deniedCheck);
    }
  }

  @Test
  public void testDdlOnQueryEndpointWithMseOptionReturnsValidationError() {
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql("CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE", null,
            "useMultistageEngine=true", null)
    );
    Assert.assertTrue(response.contains(String.valueOf(QueryErrorCode.QUERY_VALIDATION.getId())));
    Assert.assertTrue(response.contains("/sql/ddl"));
  }

  @Test
  public void testDdlOnQueryEndpointWithSetMseOptionReturnsValidationError() {
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql(
            "SET useMultistageEngine = 'true'; CREATE TABLE t (id INT) TABLE_TYPE = OFFLINE", null, null, null)
    );
    Assert.assertTrue(response.contains(String.valueOf(QueryErrorCode.QUERY_VALIDATION.getId())));
    Assert.assertTrue(response.contains("/sql/ddl"));
  }

  @Test
  public void testSqlOptionsDecideTheEngine() {
    // The mocked controller conf reports the multi-stage engine as disabled, so routing to it fails with INTERNAL
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql("SET useMultistageEngine = 'true'; SELECT * FROM a", null, null, null));
    Assert.assertTrue(response.contains(String.valueOf(QueryErrorCode.INTERNAL.getId())), response);
    Assert.assertTrue(response.contains("Multi-Stage query engine not enabled"), response);
  }

  @Test
  public void testIgnoredSqlOptionsDoNotDecideTheEngine() {
    mockSingleStageBrokerSelection();
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql("SET useMultistageEngine = 'true'; SELECT * FROM a", null,
            "sqlOptionsMode=ignore", null));
    Assert.assertTrue(response.contains(String.valueOf(QueryErrorCode.BROKER_RESOURCE_MISSING.getId())), response);
  }

  @Test
  public void testRejectedSqlOptionsFailBeforeRouting() {
    String response = streamingOutputToString(
        _pinotQueryResource.handleGetSql("SET useMultistageEngine = 'true'; SELECT * FROM a", null,
            "sqlOptionsMode=reject", null));
    Assert.assertTrue(response.contains(String.valueOf(QueryErrorCode.QUERY_VALIDATION.getId())), response);
    Assert.assertTrue(response.contains("useMultistageEngine"), response);
  }

  @DataProvider
  public Object[][] groupByAliasQueries() {
    String query = "SELECT col2 AS col1, COUNT(*) FROM a GROUP BY col1";
    return new Object[][]{
        // Valid on a broker with CONFIG_OF_PREFER_SELECT_ALIAS_IN_GROUP_BY: the controller finds the tables and the
        // query reaches broker selection, which fails because no table exists in the cluster
        {"SET useMultistageEngine = 'true'; " + query, QueryErrorCode.TABLE_DOES_NOT_EXIST},
        // Same, for a query that fails after the validation: with the column, HAVING compares an INT with 'late'
        {"SET useMultistageEngine = 'true'; SELECT CASE WHEN col3 > 15 THEN 'late' ELSE 'on_time' END AS col3, "
            + "COUNT(*) FROM a GROUP BY col3 HAVING col3 = 'late'", QueryErrorCode.TABLE_DOES_NOT_EXIST},
        // The query option is set explicitly, so the controller does not retry
        {"SET useMultistageEngine = 'true'; SET preferSelectAliasInGroupBy = false; " + query,
            QueryErrorCode.QUERY_VALIDATION},
        // Invalid with or without the option
        {"SET useMultistageEngine = 'true'; SELECT col2, COUNT(*) FROM a GROUP BY col1",
            QueryErrorCode.QUERY_VALIDATION},
    };
  }

  @Test(dataProvider = "groupByAliasQueries")
  public void testMultiStageTableNamesIgnoreHowGroupByNamesResolve(String sql, QueryErrorCode expectedError) {
    Schema schema = new Schema.SchemaBuilder().setSchemaName("a")
        .addSingleValueDimension("col1", DataType.STRING)
        .addSingleValueDimension("col2", DataType.STRING)
        .addMetric("col3", DataType.INT)
        .build();
    TableCache tableCache = new StaticTableCache(
        List.of(new TableConfigBuilder(TableType.OFFLINE).setTableName("a").build()), List.of(schema), null, false);
    when(_resourceManager.getTableCache()).thenReturn(tableCache);
    when(_resourceManager.getActualTableName(any(), any())).then(AdditionalAnswers.returnsFirstArg());
    when(_controllerConf.getProperty(eq(CommonConstants.Helix.CONFIG_OF_MULTI_STAGE_ENGINE_ENABLED),
        any(Boolean.class))).thenReturn(true);
    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.hasAccess(any(AccessType.class), any(), any())).thenReturn(true);
    when(accessControl.hasAccess(any(), eq(AccessType.READ), any(), eq("/sql"))).thenReturn(true);
    when(accessControl.hasAccess(any(), eq(TargetType.TABLE), any(), eq(Actions.Table.QUERY))).thenReturn(true);
    when(_accessControlFactory.create()).thenReturn(accessControl);

    String response = streamingOutputToString(_pinotQueryResource.handleGetSql(sql, null, null, null));

    assertTrue(response.contains("\"errorCode\":" + expectedError.getId()), response);
  }

  @Test
  public void testMultiStageQueryChecksTableActionBeforeRouting() {
    Schema schema = new Schema.SchemaBuilder().setSchemaName("a")
        .addSingleValueDimension("id", DataType.INT).build();
    when(_resourceManager.getTableCache()).thenReturn(new StaticTableCache(
        List.of(new TableConfigBuilder(TableType.OFFLINE).setTableName("a").build()), List.of(schema), null, false));
    when(_resourceManager.getActualTableName(any(), any())).then(AdditionalAnswers.returnsFirstArg());
    when(_controllerConf.getProperty(eq(CommonConstants.Helix.CONFIG_OF_MULTI_STAGE_ENGINE_ENABLED),
        any(Boolean.class))).thenReturn(true);
    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.hasAccess(eq(AccessType.READ), any(), eq("/sql"))).thenReturn(true);
    when(accessControl.hasAccess(eq("a"), eq(AccessType.READ), any(), eq("/sql"))).thenReturn(true);
    when(_accessControlFactory.create()).thenReturn(accessControl);

    String response = postSql("SET useMultistageEngine = 'true'; SELECT id FROM a", null);
    assertTrue(response.contains("\"errorCode\":" + QueryErrorCode.ACCESS_DENIED.getId()), response);
    verify(accessControl).hasAccess(any(), eq(TargetType.TABLE), eq("a"), eq(Actions.Table.QUERY));
    verify(_resourceManager, never()).hasOfflineTable(any());
  }

  @DataProvider
  public Object[][] timeSeriesDenials() {
    return new Object[][]{
        {"/timeseries/api/v1/query_range", false}, {"/timeseries/api/v1/query_range", true},
        {"/query/timeseries", false}, {"/query/timeseries", true}
    };
  }

  @Test(dataProvider = "timeSeriesDenials")
  public void testTimeSeriesDenialBeforeRouting(String endpoint, boolean allowRead) {
    HttpHeaders headers = mock(HttpHeaders.class);
    AccessControl access = mock(AccessControl.class);
    when(_accessControlFactory.create()).thenReturn(access);
    when(_resourceManager.getActualTableName("metrics", null)).thenReturn("metrics");
    when(access.hasAccess("metrics", AccessType.READ, headers, endpoint)).thenReturn(allowRead);
    TimeSeriesLogicalPlanner planner = mock(TimeSeriesLogicalPlanner.class);
    TimeSeriesLogicalPlanResult plan = mock(TimeSeriesLogicalPlanResult.class);
    when(planner.plan(any(), any())).thenReturn(plan);
    when(planner.getTableName(plan)).thenReturn("metrics");
    try (MockedStatic<TimeSeriesQueryEnvironment> environment = mockStatic(TimeSeriesQueryEnvironment.class)) {
      environment.when(() -> TimeSeriesQueryEnvironment.buildLogicalPlanner("promql", _controllerConf))
          .thenReturn(planner);
      WebApplicationException denied = expectThrows(WebApplicationException.class, () -> {
        if (endpoint.equals("/query/timeseries")) {
          _pinotQueryResource.handleTimeSeriesQueryPost("""
              {"language":"promql","query":"metrics","start":1,"end":2,"step":1}
              """, headers);
        } else {
          _pinotQueryResource.handleTimeSeriesQueryRange("promql", "metrics", "1", "2", "1", headers);
        }
      });
      assertEquals(denied.getResponse().getStatus(), Response.Status.FORBIDDEN.getStatusCode());
    }
    verify(access).hasAccess("metrics", AccessType.READ, headers, endpoint);
    if (allowRead) {
      verify(access).hasAccess(headers, TargetType.TABLE, "metrics", Actions.Table.QUERY);
    }
    verify(_resourceManager, never()).getBrokerInstancesFor(any());
  }

  @Test
  public void testRetryWithSelectAliasKeepsRequestOptions() {
    String query = "SET timeoutMs = 1000; SELECT col2 AS col1, COUNT(*) FROM a GROUP BY col1";
    SqlNodeAndOptions original = RequestUtils.parseQuery(query);
    RequestUtils.setOptions(original, Map.of(CommonConstants.Broker.Request.QueryOptionKey.USE_MULTISTAGE_ENGINE,
        "true"));
    Map<String, String> originalOptions = Map.copyOf(original.getOptions());

    SqlNodeAndOptions retry = PinotQueryResource.preferSelectAliasInGroupBy(query, original);

    Map<String, String> expectedOptions = new HashMap<>(originalOptions);
    expectedOptions.put(CommonConstants.Broker.Request.QueryOptionKey.PREFER_SELECT_ALIAS_IN_GROUP_BY, "true");
    assertEquals(retry.getOptions(), expectedOptions);
    assertEquals(original.getOptions(), originalOptions, "The retry must not change the original options");
    assertNotSame(retry.getSqlNode(), original.getSqlNode(), "The retry must use a new parsed query");
  }

  @DataProvider
  public Object[][] logicalTablePhysicalTables() {
    return new Object[][]{
        {Map.of("t_OFFLINE", new PhysicalTableConfig())},
        {Map.of("t_REALTIME", new PhysicalTableConfig())},
        {Map.of("t_OFFLINE", new PhysicalTableConfig(), "t_REALTIME", new PhysicalTableConfig())}
    };
  }

  @Test(dataProvider = "logicalTablePhysicalTables")
  public void testLogicalQueryAllowsReadAccessToPhysicalTables(Map<String, PhysicalTableConfig> physicalTables) {
    tableScopedBasicAuth("read");
    mockLogicalTable("lt", physicalTables);

    String response = postSql("SELECT COUNT(*) FROM lt", null, basicAuthHeaders(BASIC_AUTH_PASSWORD));

    // No broker is registered by this unit test. Reaching broker selection proves that the physical-table grant
    // passed authorization even though the principal is not granted the logical name.
    assertTrue(response.contains(String.valueOf(QueryErrorCode.BROKER_RESOURCE_MISSING.getId())), response);
    verify(_resourceManager).getBrokerInstancesFor("lt");
  }

  @DataProvider
  public Object[][] multiTableLogicalQueryPermissions() {
    Object[][] permissionCases = {
        {"table1,table2", true},
        {"table1", false},
        {"table2", false},
        {"unrelated", false},
        {"lt", false},
        {"lt,table1", false},
        {"lt,table2", false}
    };
    List<Object[]> cases = new ArrayList<>();
    for (Map<String, PhysicalTableConfig> physicalTables : List.of(
        Map.of("table1_OFFLINE", new PhysicalTableConfig(), "table2_OFFLINE", new PhysicalTableConfig()),
        Map.of("table1_REALTIME", new PhysicalTableConfig(), "table2_REALTIME", new PhysicalTableConfig()),
        Map.of("table1_OFFLINE", new PhysicalTableConfig(), "table2_REALTIME", new PhysicalTableConfig()))) {
      for (Object[] permissionCase : permissionCases) {
        cases.add(new Object[]{physicalTables, permissionCase[0], permissionCase[1]});
      }
    }

    // Keep the order stable to test denials at the first, middle, and last physical table.
    Map<String, PhysicalTableConfig> threePhysicalTables = new LinkedHashMap<>();
    threePhysicalTables.put("table1_OFFLINE", new PhysicalTableConfig());
    threePhysicalTables.put("table2_OFFLINE", new PhysicalTableConfig());
    threePhysicalTables.put("table3_OFFLINE", new PhysicalTableConfig());
    cases.add(new Object[]{threePhysicalTables, "table1,table2,table3", true});
    cases.add(new Object[]{threePhysicalTables, "table2,table3", false});
    cases.add(new Object[]{threePhysicalTables, "table1,table3", false});
    cases.add(new Object[]{threePhysicalTables, "table1,table2", false});
    return cases.toArray(Object[][]::new);
  }

  @Test(dataProvider = "multiTableLogicalQueryPermissions")
  public void testLogicalQueryRequiresReadAccessToAllPhysicalTables(Map<String, PhysicalTableConfig> physicalTables,
      String grantedTables, boolean allowed)
      throws Exception {
    tableScopedBasicAuth("read", grantedTables);
    mockLogicalTable("lt", physicalTables);

    String response = postSql("SELECT COUNT(*) FROM lt", null, basicAuthHeaders(BASIC_AUTH_PASSWORD));

    BrokerResponseNative brokerResponse = JsonUtils.stringToObject(response, BrokerResponseNative.class);
    assertEquals(brokerResponse.getExceptions().size(), 1, response);
    assertEquals(brokerResponse.getExceptions().get(0).getErrorCode(),
        (allowed ? QueryErrorCode.BROKER_RESOURCE_MISSING : QueryErrorCode.ACCESS_DENIED).getId(), response);
    if (allowed) {
      // Authorization passed if the query reaches broker selection; this unit test has no registered broker.
      verify(_resourceManager).getBrokerInstancesFor("lt");
    } else {
      verify(_resourceManager, never()).getBrokerInstancesFor(any());
    }
  }

  @Test
  public void testLogicalQueryRequiresAccessToEveryPhysicalTableNotOnlyTheReferenceTable() {
    tableScopedBasicAuth("read");
    LogicalTableConfig logicalTable = mockLogicalTable("lt",
        Map.of("t_REALTIME", new PhysicalTableConfig(), "secret_REALTIME", new PhysicalTableConfig()));
    logicalTable.setRefRealtimeTableName("t_REALTIME");

    String response = postSql("SELECT COUNT(*) FROM lt", null, basicAuthHeaders(BASIC_AUTH_PASSWORD));

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    verify(_resourceManager, never()).getBrokerInstancesFor(any());
  }

  @Test
  public void testLogicalQueryDoesNotGrantAccessToPhysicalTablesThroughTheLogicalName() {
    tableScopedBasicAuth("read");
    mockLogicalTable("t", Map.of("secret_REALTIME", new PhysicalTableConfig()));

    String response = postSql("SELECT COUNT(*) FROM t", null, basicAuthHeaders(BASIC_AUTH_PASSWORD));

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    verify(_resourceManager, never()).getBrokerInstancesFor(any());
  }

  @Test
  public void testPhysicalQueryStillRequiresReadAccessToThePhysicalTable() {
    tableScopedBasicAuth("read");
    when(_resourceManager.getActualTableName("secret_REALTIME", CommonConstants.DEFAULT_DATABASE))
        .thenReturn("secret_REALTIME");

    String response = postSql("SELECT COUNT(*) FROM secret_REALTIME", null, basicAuthHeaders(BASIC_AUTH_PASSWORD));

    assertTrue(response.contains(String.valueOf(QueryErrorCode.ACCESS_DENIED.getId())), response);
    verify(_resourceManager, never()).getBrokerInstancesFor(any());
  }

  @Test
  public void testLogicalQueryNeedsQueryActionOnLogicalAndPhysicalNames() {
    mockLogicalTable("lt", Map.of("orders_REALTIME", new PhysicalTableConfig()));
    for (String target : List.of("lt", "orders", "orders_REALTIME")) {
      RecordingAccessControl access = new RecordingAccessControl(Actions.Table.QUERY + " TABLE " + target);
      when(_accessControlFactory.create()).thenReturn(access);
      String response = postSql("SELECT COUNT(*) FROM lt", null);
      assertTrue(response.contains("\"errorCode\":" + QueryErrorCode.ACCESS_DENIED.getId()), target + " " + response);
      verify(_resourceManager, never()).getBrokerInstancesFor(any());
    }
  }

  @Test
  public void testLogicalQueryResolvesDatabaseAndCaseForAuthorizationAndBrokerSelection() {
    when(_resourceManager.getActualTableName("LT", "db1")).thenReturn("db1.lt");
    when(_tableCache.getActualLogicalTableName("db1.lt")).thenReturn("db1.LogicalTable");
    LogicalTableConfig logicalTable = new LogicalTableConfig();
    logicalTable.setPhysicalTableConfigMap(Map.of("db1.PhysicalTable_REALTIME", new PhysicalTableConfig()));
    when(_tableCache.getLogicalTableConfig("db1.LogicalTable")).thenReturn(logicalTable);
    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.hasAccess(eq("db1.PhysicalTable"), eq(AccessType.READ), any(), eq(Actions.Table.QUERY)))
        .thenReturn(true);
    when(accessControl.hasAccess(any(), eq(TargetType.TABLE), any(), eq(Actions.Table.QUERY))).thenReturn(true);
    when(_accessControlFactory.create()).thenReturn(accessControl);

    String response = postSql("SELECT COUNT(*) FROM LT", "db1");

    assertTrue(response.contains(String.valueOf(QueryErrorCode.BROKER_RESOURCE_MISSING.getId())), response);
    verify(accessControl).hasAccess(eq("db1.PhysicalTable"), eq(AccessType.READ), any(), eq(Actions.Table.QUERY));
    verify(accessControl).hasAccess(any(), eq(TargetType.TABLE), eq("db1.PhysicalTable"), eq(Actions.Table.QUERY));
    verify(accessControl).hasAccess(any(), eq(TargetType.TABLE), eq("db1.LogicalTable"), eq(Actions.Table.QUERY));
    verify(_resourceManager).getBrokerInstancesFor("db1.LogicalTable");
  }

  private LogicalTableConfig mockLogicalTable(String tableName, Map<String, PhysicalTableConfig> physicalTables) {
    when(_resourceManager.getActualTableName(tableName, CommonConstants.DEFAULT_DATABASE)).thenReturn(tableName);
    when(_tableCache.getActualLogicalTableName(tableName)).thenReturn(tableName);
    LogicalTableConfig logicalTable = new LogicalTableConfig();
    logicalTable.setPhysicalTableConfigMap(physicalTables);
    when(_tableCache.getLogicalTableConfig(tableName)).thenReturn(logicalTable);
    return logicalTable;
  }

  /// Lets a single-stage query get as far as broker selection, which fails with BROKER_RESOURCE_MISSING because no
  /// broker serves the table. Reaching that point proves the query was routed to the single-stage engine.
  private void mockSingleStageBrokerSelection() {
    when(_resourceManager.getActualTableName(any(), any())).then(AdditionalAnswers.returnsFirstArg());
    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.hasAccess(any(), eq(AccessType.READ), any(), any())).thenReturn(true);
    when(accessControl.hasAccess(any(), eq(TargetType.TABLE), any(), eq(Actions.Table.QUERY))).thenReturn(true);
    when(_accessControlFactory.create()).thenReturn(accessControl);
  }

  public static String streamingOutputToString(StreamingOutput streamingOutput) {
    try (ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream()) {
      streamingOutput.write(byteArrayOutputStream);
      return byteArrayOutputStream.toString();
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while converting StreamingOutput to String", e);
    }
  }
}
