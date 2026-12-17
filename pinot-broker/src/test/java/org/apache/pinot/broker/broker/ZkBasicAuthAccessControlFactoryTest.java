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
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.ws.rs.NotAuthorizedException;
import org.apache.helix.AccessOption;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.zkclient.IZkChildListener;
import org.apache.helix.zookeeper.zkclient.IZkDataListener;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.broker.api.HttpRequesterIdentity;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.utils.BcryptUtils;
import org.apache.pinot.common.utils.config.AccessControlUserConfigUtils;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.config.user.AccessType;
import org.apache.pinot.spi.config.user.ComponentType;
import org.apache.pinot.spi.config.user.RoleType;
import org.apache.pinot.spi.config.user.UserConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests the broker access control backed by the user configs in ZooKeeper, with the users served from a mocked
/// property store.
public class ZkBasicAuthAccessControlFactoryTest {
  private static final String USER_CONFIG_PARENT_PATH = "/CONFIGS/USER";
  private static final String USER_CONFIG_PATH_PREFIX = "/CONFIGS/USER/";

  private AccessControl _accessControl;
  private UserConfig _watchedUser;
  private ZkHelixPropertyStore<ZNRecord> _propertyStore;

  @BeforeClass
  public void setUp()
      throws Exception {
    _watchedUser = brokerUser("watched_user", "firstPassword", List.of("orders"), null,
        List.of(AccessType.READ, AccessType.DELETE));
    List<UserConfig> users = List.of(
        brokerUser("deleter", "delsecret", List.of("orders"), null, List.of(AccessType.READ, AccessType.DELETE)),
        brokerUser("reader", "readsecret", List.of("orders"), null, List.of(AccessType.READ)),
        brokerUser("typedReader", "typedsecret", List.of("orders_OFFLINE", "billing", "internal_OFFLINE"),
            List.of("billing_REALTIME", "internal"), List.of(AccessType.READ)),
        brokerUser("unrestricted", "unrsecret", null, null, null),
        brokerUser("excluder", "exclsecret", null, List.of("billing"), List.of(AccessType.READ, AccessType.DELETE)),
        _watchedUser,
        // Users of another component are not broker users
        new UserConfig("controllerDeleter", BcryptUtils.encrypt("ctrlsecret"), ComponentType.CONTROLLER.name(),
            RoleType.USER.name(), List.of("orders"), null, List.of(AccessType.READ, AccessType.DELETE)));
    @SuppressWarnings("unchecked")
    ZkHelixPropertyStore<ZNRecord> propertyStore = mock(ZkHelixPropertyStore.class);
    _propertyStore = propertyStore;
    List<String> usernamesWithComponent =
        users.stream().map(UserConfig::getUsernameWithComponent).collect(Collectors.toList());
    List<String> paths = usernamesWithComponent.stream().map(username -> USER_CONFIG_PATH_PREFIX + username)
        .collect(Collectors.toList());
    List<ZNRecord> userRecords = users.stream().map(userConfig -> {
      try {
        return AccessControlUserConfigUtils.toZNRecord(userConfig);
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
    }).collect(Collectors.toList());
    when(propertyStore.getChildNames(USER_CONFIG_PARENT_PATH, AccessOption.PERSISTENT))
        .thenReturn(usernamesWithComponent);
    when(propertyStore.get(eq(paths), isNull(), eq(AccessOption.PERSISTENT), eq(false))).thenReturn(userRecords);

    ZkBasicAuthAccessControlFactory factory = new ZkBasicAuthAccessControlFactory();
    factory.init(new PinotConfiguration(), propertyStore);
    _accessControl = factory.create();
  }

  @Test
  public void testQueryAuthorization() {
    assertTrue(_accessControl.authorize(identity("deleter", "delsecret"), Set.of("orders")).hasAccess());
    assertTrue(_accessControl.authorize(identity("deleter", "delsecret"), Set.of("orders_OFFLINE")).hasAccess());
    assertFalse(_accessControl.authorize(identity("deleter", "delsecret"), Set.of("other")).hasAccess());
    assertTrue(_accessControl.authorize(identity("deleter", "delsecret")).hasAccess());
    expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(identity(null, null)));
    expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(identity("deleter", "wrongsecret")));
    expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(identity(null, null), Set.of()));
    expectThrows(NotAuthorizedException.class,
        () -> _accessControl.authorize(identity("deleter", "wrongsecret"), Set.of("orders")));
  }

  @Test
  public void testPhysicalSourceAuthorizationUsesBothGrantNamesAndExclusions() {
    assertTrue(_accessControl.authorizePhysicalTables(identity("reader", "readsecret"),
        Set.of("orders_OFFLINE", "orders_REALTIME")).hasAccess());
    HttpRequesterIdentity typedReader = identity("typedReader", "typedsecret");
    assertEquals(_accessControl.authorizePhysicalTables(typedReader,
        Set.of("orders_OFFLINE", "orders_REALTIME", "billing_OFFLINE", "billing_REALTIME", "internal_OFFLINE"))
        .getFailedTables(), Set.of("orders_REALTIME", "billing_REALTIME", "internal_OFFLINE"));
    assertFalse(_accessControl.authorize(typedReader, Set.of("orders_OFFLINE")).hasAccess());
  }

  @Test
  public void testAuthorizationTracksUserChanges()
      throws Exception {
    String username = _watchedUser.getUserName();
    String childName = _watchedUser.getUsernameWithComponent();
    String path = USER_CONFIG_PATH_PREFIX + childName;
    ArgumentCaptor<IZkDataListener> dataListener = ArgumentCaptor.forClass(IZkDataListener.class);
    verify(_propertyStore).subscribeDataChanges(eq(path), dataListener.capture());
    HttpRequesterIdentity original = identity(username, "firstPassword");
    assertTrue(_accessControl.authorizePhysicalTables(original, Set.of("orders_OFFLINE")).hasAccess());
    assertTrue(_accessControl.authorizeDeleteRows(original, null, "orders").hasAccess());

    // Keep the bcrypt hash so the next request uses the warmed credential cache with the new grants.
    UserConfig updated = new UserConfig(username, _watchedUser.getPassword(), ComponentType.BROKER.name(),
        RoleType.USER.name(), List.of("orders", "inventory"), List.of("orders"), List.of(AccessType.READ));
    ZNRecord updatedRecord = AccessControlUserConfigUtils.toZNRecord(updated);
    try (MockedStatic<BcryptUtils> bcrypt = mockStatic(BcryptUtils.class)) {
      bcrypt.when(() -> BcryptUtils.checkpwWithCache(eq("firstPassword"), eq(_watchedUser.getPassword()), any()))
          .thenAnswer(invocation -> {
            boolean matches = (boolean) invocation.callRealMethod();
            dataListener.getValue().handleDataChange(path, updatedRecord);
            return matches;
          });
      expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(original));
    }
    assertFalse(_accessControl.authorizePhysicalTables(original, Set.of("orders_OFFLINE")).hasAccess());
    assertTrue(_accessControl.authorizePhysicalTables(original, Set.of("inventory_OFFLINE")).hasAccess());
    assertFalse(_accessControl.authorizeDeleteRows(original, null, "inventory").hasAccess());

    UserConfig rotated = brokerUser(username, "secondPassword", List.of("inventory"), null, List.of(AccessType.READ));
    ZNRecord rotatedRecord = AccessControlUserConfigUtils.toZNRecord(rotated);
    dataListener.getValue().handleDataChange(path, rotatedRecord);
    expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(original));
    HttpRequesterIdentity current = identity(username, "secondPassword");
    assertTrue(_accessControl.authorizePhysicalTables(current, Set.of("inventory_OFFLINE")).hasAccess());

    dataListener.getValue().handleDataDeleted(path);
    expectThrows(NotAuthorizedException.class, () -> _accessControl.authorize(current));
    ArgumentCaptor<IZkChildListener> childListener = ArgumentCaptor.forClass(IZkChildListener.class);
    verify(_propertyStore).subscribeChildChanges(eq(USER_CONFIG_PARENT_PATH), childListener.capture());
    when(_propertyStore.get(eq(List.of(path)), isNull(), eq(AccessOption.PERSISTENT), eq(false)))
        .thenReturn(List.of(rotatedRecord));
    childListener.getValue().handleChildChange(USER_CONFIG_PARENT_PATH, List.of(childName));
    assertTrue(_accessControl.authorizePhysicalTables(current, Set.of("inventory_OFFLINE")).hasAccess());
  }

  @Test
  public void testCatalogReadRequiresUnrestrictedTableAccess() {
    assertFalse(_accessControl.authorizeCatalogRead(identity("reader", "readsecret"), null).hasAccess());
    assertFalse(_accessControl.authorizeCatalogRead(identity("excluder", "exclsecret"), null).hasAccess());
    assertTrue(_accessControl.authorizeCatalogRead(identity("unrestricted", "unrsecret"), null).hasAccess());
  }

  @Test
  public void testDeleteRowsRequiresTheDeletePermission() {
    assertDeleteRows("deleter", "delsecret", "orders", true, "");
    assertDeleteRows("deleter", "delsecret", "other", false,
        "Principal: deleter does not have access to table: other");
    assertDeleteRows("reader", "readsecret", "orders", false,
        "Principal: reader is not granted the DELETE permission");
    // A user without permissions queries every table, but only deletes rows when granted the permission
    assertDeleteRows("unrestricted", "unrsecret", "orders", false,
        "Principal: unrestricted is not granted the DELETE permission");
    // Credentials of a user of another component, or wrong ones, are not broker credentials
    assertDeleteRows("controllerDeleter", "ctrlsecret", "orders", false, "Missing or invalid credentials");
    assertDeleteRows("deleter", "wrongsecret", "orders", false, "Missing or invalid credentials");
    assertDeleteRows(null, null, "orders", false, "Missing or invalid credentials");
  }

  @Test
  public void testDeleteRowsChecksTheRawTableName() {
    // Tables are matched by raw name, as for queries
    for (String tableName : List.of("orders_OFFLINE", "orders_REALTIME")) {
      assertDeleteRows("deleter", "delsecret", tableName, true, "");
    }
    for (String tableName : List.of("billing", "billing_OFFLINE", "billing_REALTIME")) {
      assertDeleteRows("excluder", "exclsecret", tableName, false,
          "Principal: excluder does not have access to table: " + tableName);
    }
    assertDeleteRows("excluder", "exclsecret", "other_OFFLINE", true, "");
  }

  private void assertDeleteRows(@Nullable String username, @Nullable String password, String tableName,
      boolean expectedAccess, String expectedMessage) {
    AuthorizationResult result = _accessControl.authorizeDeleteRows(identity(username, password), null, tableName);
    assertEquals(result.hasAccess(), expectedAccess, username + " on " + tableName);
    assertEquals(result.getFailureMessage(), expectedMessage);
  }

  private static UserConfig brokerUser(String username, String password, @Nullable List<String> tables,
      @Nullable List<String> excludeTables, @Nullable List<AccessType> permissions) {
    return new UserConfig(username, BcryptUtils.encrypt(password), ComponentType.BROKER.name(), RoleType.USER.name(),
        tables, excludeTables, permissions);
  }

  /// Identity with the basic auth credentials, or without an `Authorization` header when the username is null.
  private static HttpRequesterIdentity identity(@Nullable String username, @Nullable String password) {
    Multimap<String, String> headers = ArrayListMultimap.create();
    if (username != null) {
      headers.put("authorization", BasicAuthTokenUtils.toBasicAuthToken(username, password));
    }
    HttpRequesterIdentity identity = new HttpRequesterIdentity();
    identity.setHttpHeaders(headers);
    return identity;
  }
}
