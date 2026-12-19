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

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Multimap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.ws.rs.NotAuthorizedException;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.api.HttpRequesterIdentity;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.request.QuerySource;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;


public class BasicAuthAccessControlTest {
  private static final String TOKEN_USER = "Basic dXNlcjpzZWNyZXQ"; // user:secret
  private static final String TOKEN_ADMIN = "Basic YWRtaW46dmVyeXNlY3JldA"; // admin:verysecret
  private static final String TOKEN_DELETER = "Basic ZGVsZXRlcjpkZWxzZWNyZXQ="; // deleter:delsecret
  private static final String TOKEN_READER = "Basic cmVhZGVyOnJlYWRzZWNyZXQ="; // reader:readsecret
  private static final String TOKEN_EXCLUDER = "Basic ZXhjbHVkZXI6ZXhjbHNlY3JldA=="; // excluder:exclsecret
  // typedDeleter:typedsecret
  private static final String TOKEN_TYPED_DELETER = "Basic dHlwZWREZWxldGVyOnR5cGVkc2VjcmV0";
  private static final String TOKEN_STAR = "Basic c3RhcjpzdGFyc2VjcmV0"; // star:starsecret
  // upperDeleter:uppersecret
  private static final String TOKEN_UPPER_DELETER = "Basic dXBwZXJEZWxldGVyOnVwcGVyc2VjcmV0";

  private static final String HEADER_AUTHORIZATION = "authorization";

  private AccessControl _accessControl;

  Set<String> _tableNames;

  @BeforeClass
  public void setup() {
    Map<String, Object> config = new HashMap<>();
    config.put("principals", "admin,user,deleter,reader,excluder,typedDeleter,star,upperDeleter");
    config.put("principals.admin.password", "verysecret");
    config.put("principals.admin.logicalOrders.rls", "visible = true");
    config.put("principals.user.password", "secret");
    config.put("principals.user.tables", "lessImportantStuff,lesserImportantStuff,leastImportantStuff");
    config.put("principals.user.lessImportantStuff_OFFLINE.rls", "true");
    config.put("principals.deleter.password", "delsecret");
    config.put("principals.deleter.tables", "lessImportantStuff");
    config.put("principals.deleter.permissions", "read,delete");
    config.put("principals.reader.password", "readsecret");
    config.put("principals.reader.tables", "lessImportantStuff");
    config.put("principals.reader.permissions", "read");
    config.put("principals.excluder.password", "exclsecret");
    config.put("principals.excluder.excludeTables", "billing,internal_OFFLINE");
    config.put("principals.excluder.permissions", "read,delete");
    config.put("principals.typedDeleter.password", "typedsecret");
    config.put("principals.typedDeleter.tables", "lessImportantStuff_OFFLINE");
    config.put("principals.typedDeleter.lessImportantStuff.rls", "true");
    config.put("principals.typedDeleter.lessImportantStuff_OFFLINE.rls", "visible = true");
    config.put("principals.typedDeleter.logicalOrders.rls", "visible = true");
    config.put("principals.typedDeleter.permissions", "read,delete");
    config.put("principals.star.password", "starsecret");
    config.put("principals.star.permissions", "*");
    config.put("principals.upperDeleter.password", "uppersecret");
    config.put("principals.upperDeleter.tables", "lessImportantStuff");
    config.put("principals.upperDeleter.permissions", "read,DELETE");

    _tableNames = new HashSet<>();
    _tableNames.add("lessImportantStuff");
    _tableNames.add("lesserImportantStuff");
    _tableNames.add("leastImportantStuff");

    AccessControlFactory factory = new BasicAuthAccessControlFactory();
    factory.init(new PinotConfiguration(config));

    _accessControl = factory.create();
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testNullEntity() {
    _accessControl.authorize(null, (BrokerRequest) null);
  }

  @Test
  public void testNullToken() {
    Multimap<String, String> headers = ArrayListMultimap.create();

    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);

    NotAuthorizedException e =
        expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(identity, (BrokerRequest) null));
    assertEquals(e.getResponse().getStatus(), 401);
  }

  @Test
  public void testAllow() {
    Multimap<String, String> headers = ArrayListMultimap.create();
    headers.put(HEADER_AUTHORIZATION, TOKEN_USER);

    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);

    QuerySource source = new QuerySource();
    source.setTableName("lessImportantStuff");

    BrokerRequest request = new BrokerRequest();
    request.setQuerySource(source);

    Assert.assertTrue(_accessControl.authorize(identity, request).hasAccess());
    Assert.assertTrue(_accessControl.authorize(identity, _tableNames).hasAccess());
  }

  @Test
  public void testDeny() {
    Multimap<String, String> headers = ArrayListMultimap.create();
    headers.put(HEADER_AUTHORIZATION, TOKEN_USER);

    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);

    QuerySource source = new QuerySource();
    source.setTableName("veryImportantStuff");

    BrokerRequest request = new BrokerRequest();
    request.setQuerySource(source);
    AuthorizationResult authorizationResult = _accessControl.authorize(identity, request);
    Assert.assertFalse(authorizationResult.hasAccess());
    Assert.assertEquals(authorizationResult.getFailureMessage(),
        "Authorization Failed for tables: [veryImportantStuff]");

    Set<String> tableNames = new HashSet<>();
    tableNames.add("veryImportantStuff");
    authorizationResult = _accessControl.authorize(identity, tableNames);
    Assert.assertFalse(authorizationResult.hasAccess());
    Assert.assertEquals(authorizationResult.getFailureMessage(),
        "Authorization Failed for tables: [veryImportantStuff]");
    tableNames.add("lessImportantStuff");
    authorizationResult = _accessControl.authorize(identity, tableNames);
    Assert.assertFalse(authorizationResult.hasAccess());
    Assert.assertEquals(authorizationResult.getFailureMessage(),
        "Authorization Failed for tables: [veryImportantStuff]");
    tableNames.add("lesserImportantStuff");
    authorizationResult = _accessControl.authorize(identity, tableNames);
    Assert.assertFalse(authorizationResult.hasAccess());
    Assert.assertEquals(authorizationResult.getFailureMessage(),
        "Authorization Failed for tables: [veryImportantStuff]");
  }

  @Test
  public void testAllowAll() {
    Multimap<String, String> headers = ArrayListMultimap.create();
    headers.put(HEADER_AUTHORIZATION, TOKEN_ADMIN);

    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);

    QuerySource source = new QuerySource();
    source.setTableName("veryImportantStuff");

    BrokerRequest request = new BrokerRequest();
    request.setQuerySource(source);
    AuthorizationResult authorizationResult = _accessControl.authorize(identity, request);
    Assert.assertTrue(authorizationResult.hasAccess());
    Assert.assertEquals(authorizationResult.getFailureMessage(), "");

    Set<String> tableNames = new HashSet<>();
    tableNames.add("lessImportantStuff");
    tableNames.add("veryImportantStuff");
    tableNames.add("lesserImportantStuff");

    authorizationResult = _accessControl.authorize(identity, tableNames);
    Assert.assertTrue(authorizationResult.hasAccess());
    Assert.assertEquals(authorizationResult.getFailureMessage(), "");
  }

  @Test
  public void testAllowNonTable() {
    Multimap<String, String> headers = ArrayListMultimap.create();
    headers.put(HEADER_AUTHORIZATION, TOKEN_USER);

    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);

    BrokerRequest request = new BrokerRequest();
    AuthorizationResult authorizationResult = _accessControl.authorize(identity, request);
    Assert.assertTrue(authorizationResult.hasAccess());

    Set<String> tableNames = new HashSet<>();
    authorizationResult = _accessControl.authorize(identity, tableNames);
    Assert.assertTrue(authorizationResult.hasAccess());
  }

  @Test
  public void testNormalizeToken() {
    Multimap<String, String> headers = ArrayListMultimap.create();
    headers.put(HEADER_AUTHORIZATION, "  " + TOKEN_USER + "== ");

    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);

    QuerySource source = new QuerySource();
    source.setTableName("lessImportantStuff");

    BrokerRequest request = new BrokerRequest();
    request.setQuerySource(source);

    Assert.assertTrue(_accessControl.authorize(identity, request).hasAccess());
    Assert.assertTrue(_accessControl.authorize(identity, _tableNames).hasAccess());
  }

  @Test
  public void testDeleteRowsRequiresTheDeletePermission() {
    assertDeleteRows(TOKEN_DELETER, "lessImportantStuff", true, "");
    assertDeleteRows(TOKEN_DELETER, "veryImportantStuff", false,
        "Principal: deleter does not have access to table: veryImportantStuff");
    assertDeleteRows(TOKEN_READER, "lessImportantStuff", false,
        "Principal: reader is not granted the DELETE permission");
    // Principals configured without permissions query their tables, but only delete rows when granted the permission
    assertDeleteRows(TOKEN_USER, "lessImportantStuff", false, "Principal: user is not granted the DELETE permission");
    assertDeleteRows(TOKEN_ADMIN, "lessImportantStuff", false, "Principal: admin is not granted the DELETE permission");
    // `*` grants no permission explicitly: the principal queries every table, but does not delete rows
    assertDeleteRows(TOKEN_STAR, "lessImportantStuff", false, "Principal: star is not granted the DELETE permission");
    // Permissions are matched case-insensitively
    assertDeleteRows(TOKEN_UPPER_DELETER, "lessImportantStuff", true, "");
    assertDeleteRows(null, "lessImportantStuff", false, "Missing or invalid credentials");
    assertDeleteRows("Basic d3Jvbmc6Y3JlZGVudGlhbHM=", "lessImportantStuff", false, "Missing or invalid credentials");
  }

  @Test
  public void testExcludedTableIsNotQueriedByItsTypedName() {
    // excludeTables lists raw names, and the query path checks it on the raw name as the DELETE path does: a type
    // suffix does not bypass an excluded table, while the other tables are still queried
    Multimap<String, String> headers = ArrayListMultimap.create();
    headers.put(HEADER_AUTHORIZATION, TOKEN_EXCLUDER);
    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);

    for (String tableName : List.of("billing", "billing_OFFLINE", "billing_REALTIME")) {
      AuthorizationResult authorizationResult = _accessControl.authorize(identity, Set.of(tableName));
      Assert.assertFalse(authorizationResult.hasAccess(), tableName);
      assertEquals(authorizationResult.getFailureMessage(), "Authorization Failed for tables: [" + tableName + "]");

      QuerySource source = new QuerySource();
      source.setTableName(tableName);
      BrokerRequest request = new BrokerRequest();
      request.setQuerySource(source);
      authorizationResult = _accessControl.authorize(identity, request);
      Assert.assertFalse(authorizationResult.hasAccess(), tableName);
      assertEquals(authorizationResult.getFailureMessage(), "Authorization Failed for tables: [" + tableName + "]");
    }
    AuthorizationResult authorizationResult =
        _accessControl.authorize(identity, Set.of("lessImportantStuff", "billing_OFFLINE"));
    Assert.assertFalse(authorizationResult.hasAccess());
    assertEquals(authorizationResult.getFailureMessage(), "Authorization Failed for tables: [billing_OFFLINE]");
    Assert.assertTrue(_accessControl.authorize(identity, Set.of("other", "other_OFFLINE")).hasAccess());
    Assert.assertTrue(_accessControl.authorize(identity, _tableNames).hasAccess());
  }

  @Test
  public void testLookupAuthorizationUsesBothPolicyNames() {
    String table = "lessImportantStuff_OFFLINE";
    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    Multimap<String, String> headers = ArrayListMultimap.create();
    identity.setHttpHeaders(headers);

    headers.put(HEADER_AUTHORIZATION, TOKEN_USER);
    Assert.assertTrue(_accessControl.authorizeLookupTables(identity, Set.of(table)).hasAccess());
    Assert.assertFalse(_accessControl.authorize(identity, Set.of(table)).hasAccess());
    Assert.assertTrue(_accessControl.hasLookupTableRowFilters(identity, table));

    headers.replaceValues(HEADER_AUTHORIZATION, List.of(TOKEN_TYPED_DELETER));
    Assert.assertTrue(_accessControl.authorizeLookupTables(identity, Set.of(table)).hasAccess());
    Assert.assertTrue(_accessControl.hasLookupTableRowFilters(identity, table));

    headers.replaceValues(HEADER_AUTHORIZATION, List.of(TOKEN_EXCLUDER));
    assertEquals(_accessControl.authorizeLookupTables(identity, Set.of("billing_OFFLINE", "internal_OFFLINE", table))
        .getFailedTables(), Set.of("billing_OFFLINE", "internal_OFFLINE"));
    Assert.assertFalse(_accessControl.hasLookupTableRowFilters(identity, table));
  }

  @Test
  public void testLogicalScanPolicyLookupDistinguishesUnreadableFromMissing() {
    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    Multimap<String, String> headers = ArrayListMultimap.create();
    identity.setHttpHeaders(headers);

    String source = "lessImportantStuff_OFFLINE";
    headers.put(HEADER_AUTHORIZATION, TOKEN_TYPED_DELETER);
    Assert.assertTrue(_accessControl.authorizePhysicalTables(identity, Set.of(source)).hasAccess());
    assertEquals(_accessControl.getRowFiltersForLogicalScan(identity, source), Optional.of(List.of("visible = true")));
    assertEquals(_accessControl.getRowFiltersForLogicalScan(identity, "lessImportantStuff"), Optional.empty());
    assertEquals(_accessControl.getRowFiltersForLogicalScan(identity, "logicalOrders"), Optional.empty());
    assertEquals(_accessControl.getRowFiltersForLogicalScan(identity, "unconfigured"), Optional.of(List.of()));

    headers.replaceValues(HEADER_AUTHORIZATION, List.of(TOKEN_USER));
    Assert.assertTrue(_accessControl.authorizePhysicalTables(identity, Set.of(source)).hasAccess());
    assertEquals(_accessControl.getRowFiltersForLogicalScan(identity, source), Optional.empty());
    Assert.assertTrue(_accessControl.hasPhysicalTableRowFilters(identity, source));

    headers.replaceValues(HEADER_AUTHORIZATION, List.of(TOKEN_ADMIN));
    Assert.assertTrue(_accessControl.authorize(identity, Set.of("logicalOrders")).hasAccess());
    assertEquals(_accessControl.getRowFiltersForLogicalScan(identity, "logicalOrders"), Optional.empty());
  }

  @Test
  public void testDeleteRowsChecksTheRawTableName() {
    // excludeTables lists raw names: a type suffix does not bypass it
    assertDeleteRows(TOKEN_EXCLUDER, "billing", false, "Principal: excluder does not have access to table: billing");
    for (String tableName : List.of("billing_OFFLINE", "billing_REALTIME")) {
      assertDeleteRows(TOKEN_EXCLUDER, tableName, false,
          "Principal: excluder does not have access to table: " + tableName);
    }
    assertDeleteRows(TOKEN_EXCLUDER, "other_OFFLINE", true, "");
    // A principal listing its tables by raw name deletes from them by raw name, as it queries them
    assertDeleteRows(TOKEN_DELETER, "lessImportantStuff_OFFLINE", false,
        "Principal: deleter does not have access to table: lessImportantStuff_OFFLINE");
    // A principal listing a table with its type suffix deletes from it by that name, as it queries it: the raw name
    // is only checked against excludeTables
    assertDeleteRows(TOKEN_TYPED_DELETER, "lessImportantStuff_OFFLINE", true, "");
    for (String tableName : List.of("lessImportantStuff", "lessImportantStuff_REALTIME")) {
      assertDeleteRows(TOKEN_TYPED_DELETER, tableName, false,
          "Principal: typedDeleter does not have access to table: " + tableName);
    }
  }

  private void assertDeleteRows(String token, String tableName, boolean expectedAccess, String expectedMessage) {
    Multimap<String, String> headers = ArrayListMultimap.create();
    if (token != null) {
      headers.put(HEADER_AUTHORIZATION, token);
    }
    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);
    AuthorizationResult result = _accessControl.authorizeDeleteRows(identity, null, tableName);
    assertEquals(result.hasAccess(), expectedAccess, token + " on " + tableName);
    assertEquals(result.getFailureMessage(), expectedMessage);
  }
}
