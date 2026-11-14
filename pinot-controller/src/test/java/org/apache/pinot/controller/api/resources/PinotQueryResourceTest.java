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

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MultivaluedHashMap;
import javax.ws.rs.core.StreamingOutput;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.access.AccessControl;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.access.BasicAuthAccessControlFactory;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.PhysicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.JsonUtils;
import org.mockito.AdditionalAnswers;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;


public class PinotQueryResourceTest {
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
  public void testLogicalQueryResolvesDatabaseAndCaseForAuthorizationAndBrokerSelection() {
    when(_resourceManager.getActualTableName("LT", "db1")).thenReturn("db1.lt");
    when(_tableCache.getActualLogicalTableName("db1.lt")).thenReturn("db1.LogicalTable");
    LogicalTableConfig logicalTable = new LogicalTableConfig();
    logicalTable.setPhysicalTableConfigMap(Map.of("db1.PhysicalTable_REALTIME", new PhysicalTableConfig()));
    when(_tableCache.getLogicalTableConfig("db1.LogicalTable")).thenReturn(logicalTable);
    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.hasAccess(eq("db1.PhysicalTable"), eq(AccessType.READ), any(), eq(Actions.Table.QUERY)))
        .thenReturn(true);
    when(_accessControlFactory.create()).thenReturn(accessControl);

    String response = postSql("SELECT COUNT(*) FROM LT", "db1");

    assertTrue(response.contains(String.valueOf(QueryErrorCode.BROKER_RESOURCE_MISSING.getId())), response);
    verify(accessControl).hasAccess(eq("db1.PhysicalTable"), eq(AccessType.READ), any(), eq(Actions.Table.QUERY));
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
    return postSql(sql, database, Map.of());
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
        JsonUtils.newObjectNode().put("sql", sql).toString(), httpHeaders));
  }

  /// Lets a single-stage query get as far as broker selection, which fails with BROKER_RESOURCE_MISSING because no
  /// broker serves the table. Reaching that point proves the query was routed to the single-stage engine.
  private void mockSingleStageBrokerSelection() {
    when(_resourceManager.getActualTableName(any(), any())).then(AdditionalAnswers.returnsFirstArg());
    AccessControl accessControl = mock(AccessControl.class);
    when(accessControl.hasAccess(any(), eq(AccessType.READ), any(), any())).thenReturn(true);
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
