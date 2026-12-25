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
package org.apache.pinot.controller.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.pinot.client.admin.UserAdminClient;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.utils.BcryptUtils;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.api.resources.PinotAccessControlUserRestletResource;
import org.apache.pinot.controller.helix.ControllerTest;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.spi.config.user.ComponentType;
import org.apache.pinot.spi.config.user.RoleType;
import org.apache.pinot.spi.config.user.UserConfig;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.UserConfigBuilder;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class PinotAccessControlUserRestletResourceTest {
  private static final ControllerTest TEST_INSTANCE = ControllerTest.getInstance();

  private final UserConfigBuilder _userConfigBuilder = new UserConfigBuilder();

  @BeforeClass
  public void setup()
      throws Exception {
    TEST_INSTANCE.setupSharedStateAndValidate();
    _userConfigBuilder.setUsername("testUser").setPassword("123456").setComponentType(ComponentType.CONTROLLER)
        .setRoleType(RoleType.USER);
  }

  @Test
  public void testUpdateUserConfig()
      throws Exception {
    String username = "updateTC";
    UserConfig config = _userConfigBuilder.setUsername(username).setComponentType(ComponentType.CONTROLLER).build();
    String key = config.getUsernameWithComponent();
    UserAdminClient client = TEST_INSTANCE.getOrCreateAdminClient().getUserClient();
    client.createUser(config.toJsonString());

    ObjectNode user = (ObjectNode) JsonUtils.stringToJsonNode(client.getUser(username, "CONTROLLER")).get(key);
    assertEquals(user.get("role").asText(), "USER");
    assertFalse(user.has("password"));
    String users = ControllerTest.sendGetRequest(TEST_INSTANCE.getControllerBaseApiUrl() + "/users");
    assertEquals(JsonUtils.stringToJsonNode(users).get("users").get(key), user);

    user.put("role", "ADMIN");
    user.remove(UserConfig.PERMISSIONS_KEY);
    client.updateUser(username, "CONTROLLER", false, user.toString());
    UserConfig stored = ZKMetadataProvider.getUserConfig(TEST_INSTANCE.getPropertyStore(), key);
    assertEquals(stored.getRoleType(), RoleType.ADMIN);
    assertTrue(BcryptUtils.checkpw(config.getPassword(), stored.getPassword()));

    user.put("password", "654321");
    user.putNull(UserConfig.PERMISSIONS_KEY);
    JsonNode response = JsonUtils.stringToJsonNode(client.updateUser(username, "CONTROLLER", true, user.toString()));
    assertTrue(response.has("status"));
    stored = ZKMetadataProvider.getUserConfig(TEST_INSTANCE.getPropertyStore(), key);
    assertTrue(BcryptUtils.checkpw("654321", stored.getPassword()));
  }

  @Test
  public void testInvalidUserUpdatesLeaveRecordUnchanged()
      throws Exception {
    String username = "invalidEdit";
    UserConfig config = _userConfigBuilder.setUsername(username).setComponentType(ComponentType.CONTROLLER).build();
    PinotHelixResourceManager manager = TEST_INSTANCE.getHelixResourceManager();
    manager.addUser(config);
    String path = ZKMetadataProvider.constructPropertyStorePathForUserConfig(config.getUsernameWithComponent());
    int version = ZKMetadataProvider.getZnRecord(TEST_INSTANCE.getPropertyStore(), path).getVersion();

    PinotAccessControlUserRestletResource resource = new PinotAccessControlUserRestletResource(manager);
    ControllerApplicationException missingComponent = expectThrows(ControllerApplicationException.class,
        () -> resource.updateUserConfig(username, null, false, config.toJsonString()));
    assertEquals(missingComponent.getResponse().getStatus(), 400);

    ObjectNode edit = (ObjectNode) config.toJsonNode();
    edit.put(UserConfig.USERNAME_KEY, "anotherUser");
    ControllerApplicationException mismatchedUser = expectThrows(ControllerApplicationException.class,
        () -> resource.updateUserConfig(username, "CONTROLLER", false, edit.toString()));
    assertEquals(mismatchedUser.getResponse().getStatus(), 400);

    edit.put(UserConfig.USERNAME_KEY, username);
    edit.putArray(UserConfig.FINE_GRAINED_PERMISSIONS_KEY).add(" ");
    ControllerApplicationException blankPermission = expectThrows(ControllerApplicationException.class,
        () -> resource.updateUserConfig(username, "CONTROLLER", false, edit.toString()));
    assertEquals(blankPermission.getResponse().getStatus(), 400);

    edit.remove(UserConfig.FINE_GRAINED_PERMISSIONS_KEY);
    edit.putArray(UserConfig.PERMISSIONS_KEY).addNull();
    ControllerApplicationException nullPermission = expectThrows(ControllerApplicationException.class,
        () -> resource.updateUserConfig(username, "CONTROLLER", false, edit.toString()));
    assertEquals(nullPermission.getResponse().getStatus(), 400);
    assertEquals(ZKMetadataProvider.getZnRecord(TEST_INSTANCE.getPropertyStore(), path).getVersion(), version);
  }

  @Test
  public void testConcurrentUserUpdate()
      throws Exception {
    String username = "concurrentEdit";
    UserConfig config = _userConfigBuilder.setUsername(username).setComponentType(ComponentType.CONTROLLER).build();
    String key = config.getUsernameWithComponent();
    UserAdminClient client = TEST_INSTANCE.getOrCreateAdminClient().getUserClient();
    client.createUser(config.toJsonString());
    ObjectNode roleEdit = (ObjectNode) JsonUtils.stringToJsonNode(client.getUser(username, "CONTROLLER")).get(key);
    roleEdit.put("role", "ADMIN");

    // Commit the second edit after the first has read its version, immediately before its real ZooKeeper write.
    PinotHelixResourceManager manager = spy(TEST_INSTANCE.getHelixResourceManager());
    doAnswer(invocation -> {
      config.setPassword("654321");
      client.updateUser(username, "CONTROLLER", true, config.toJsonString());
      return invocation.callRealMethod();
    }).when(manager).updateUserConfig(any(UserConfig.class), anyInt());

    PinotAccessControlUserRestletResource resource = new PinotAccessControlUserRestletResource(manager);
    ControllerApplicationException conflict = expectThrows(ControllerApplicationException.class,
        () -> resource.updateUserConfig(username, "CONTROLLER", false, roleEdit.toString()));
    assertEquals(conflict.getResponse().getStatus(), 409);
    UserConfig stored = ZKMetadataProvider.getUserConfig(TEST_INSTANCE.getPropertyStore(), key);
    assertEquals(stored.getRoleType(), RoleType.USER);
    assertTrue(BcryptUtils.checkpw("654321", stored.getPassword()));
  }

  @Test
  public void testConcurrentUserDeletion()
      throws Exception {
    String username = "concurrentDelete";
    UserConfig config = _userConfigBuilder.setUsername(username).setComponentType(ComponentType.CONTROLLER).build();
    String key = config.getUsernameWithComponent();
    UserAdminClient client = TEST_INSTANCE.getOrCreateAdminClient().getUserClient();
    client.createUser(config.toJsonString());
    config.setRole("ADMIN");
    PinotHelixResourceManager manager = spy(TEST_INSTANCE.getHelixResourceManager());
    doAnswer(invocation -> {
      client.deleteUser(username, "CONTROLLER");
      return invocation.callRealMethod();
    }).when(manager).updateUserConfig(any(UserConfig.class), anyInt());

    PinotAccessControlUserRestletResource resource = new PinotAccessControlUserRestletResource(manager);
    ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
        () -> resource.updateUserConfig(username, "CONTROLLER", false, config.toJsonString()));
    assertEquals(failure.getResponse().getStatus(), 404);
    ControllerApplicationException retry = expectThrows(ControllerApplicationException.class,
        () -> resource.updateUserConfig(username, "CONTROLLER", false, config.toJsonString()));
    assertEquals(retry.getResponse().getStatus(), 404);
    assertNull(ZKMetadataProvider.getUserConfig(TEST_INSTANCE.getPropertyStore(), key));
  }

  @Test
  public void testFailedUserWriteWithUnchangedVersion()
      throws Exception {
    String username = "failedEdit";
    UserConfig config = _userConfigBuilder.setUsername(username).setComponentType(ComponentType.CONTROLLER).build();
    TEST_INSTANCE.getHelixResourceManager().addUser(config);
    config.setRole("ADMIN");
    PinotHelixResourceManager manager = spy(TEST_INSTANCE.getHelixResourceManager());
    doReturn(false).when(manager).updateUserConfig(any(UserConfig.class), anyInt());
    PinotAccessControlUserRestletResource resource = new PinotAccessControlUserRestletResource(manager);
    ControllerApplicationException failure = expectThrows(ControllerApplicationException.class,
        () -> resource.updateUserConfig(username, "CONTROLLER", false, config.toJsonString()));
    assertEquals(failure.getResponse().getStatus(), 500);
  }

  @Test
  public void testDeleteUser()
      throws Exception {
    // Case 1: Create a CONTORLLER user and delete it directly w/o using query param.
    UserConfig controllerUserConfig =
        _userConfigBuilder.setUsername("user1").setComponentType(ComponentType.CONTROLLER).build();
    String creationResponse =
        TEST_INSTANCE.getOrCreateAdminClient().getUserClient().createUser(controllerUserConfig.toJsonString());
    assertEquals(creationResponse, "{\"status\":\"User user1_CONTROLLER has been successfully added!\"}");

    // Delete controller user using CONTROLLER suffix
    String deleteResponse =
        TEST_INSTANCE.getOrCreateAdminClient().getUserClient().deleteUser("user1", "CONTROLLER");
    assertEquals(deleteResponse, "{\"status\":\"User: user1_CONTROLLER has been successfully deleted\"}");

    // Case 2: Create a BROKER user and delete it directly w/o using query param.
    UserConfig brokerUserConfig =
        _userConfigBuilder.setUsername("user1").setComponentType(ComponentType.BROKER).build();
    creationResponse =
        TEST_INSTANCE.getOrCreateAdminClient().getUserClient().createUser(brokerUserConfig.toJsonString());
    assertEquals(creationResponse, "{\"status\":\"User user1_BROKER has been successfully added!\"}");

    // Delete controller user using BROKER suffix
    deleteResponse = TEST_INSTANCE.getOrCreateAdminClient().getUserClient().deleteUser("user1", "BROKER");
    assertEquals(deleteResponse, "{\"status\":\"User: user1_BROKER has been successfully deleted\"}");
  }
}
