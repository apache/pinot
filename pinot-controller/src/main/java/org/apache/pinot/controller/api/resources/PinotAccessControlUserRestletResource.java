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
import io.swagger.annotations.Api;
import io.swagger.annotations.ApiKeyAuthDefinition;
import io.swagger.annotations.ApiOperation;
import io.swagger.annotations.ApiParam;
import io.swagger.annotations.Authorization;
import io.swagger.annotations.SecurityDefinition;
import io.swagger.annotations.SwaggerDefinition;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.inject.Inject;
import javax.ws.rs.DELETE;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.PUT;
import javax.ws.rs.Path;
import javax.ws.rs.PathParam;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.helix.AccessOption;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.ZKMetadataProvider;
import org.apache.pinot.common.utils.BcryptUtils;
import org.apache.pinot.common.utils.config.AccessControlUserConfigUtils;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.access.Authenticate;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.api.exception.UserAlreadyExistsException;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.Authorize;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.spi.config.user.ComponentType;
import org.apache.pinot.spi.config.user.UserConfig;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.spi.utils.CommonConstants.SWAGGER_AUTHORIZATION_KEY;


@Api(tags = Constants.USER_TAG, authorizations = {@Authorization(value = SWAGGER_AUTHORIZATION_KEY)})
@SwaggerDefinition(securityDefinition = @SecurityDefinition(apiKeyAuthDefinitions = @ApiKeyAuthDefinition(name =
    HttpHeaders.AUTHORIZATION, in = ApiKeyAuthDefinition.ApiKeyLocation.HEADER, key = SWAGGER_AUTHORIZATION_KEY,
    description = "The format of the key is  ```\"Basic <token>\" or \"Bearer <token>\"```")))
@Path("/")
public class PinotAccessControlUserRestletResource {
  /// URI Mappings:
  /// - "/user", "/users/": List all the users
  /// - "/users/{username}", "/users/{username}/": List config for specified username.
  ///
  /// - "/user", "/users/" : Add a user
  ///
  /// ```
  /// POST Request Body Example :
  ///  {
  ///   "username": "user1",
  ///   "password": "user1@passwd",
  ///   "component": "BROKER",
  ///   "role" : "ADMIN",
  ///   "tables": ["table1", "table2"],
  ///   "permissions": ["READ"]
  ///  }
  /// ```
  ///
  ///  - "/users/{username}", "/users/{username}/"
  ///  For a role-only edit, submit the user object from the GET response with the new role.
  ///  Include a password only for an explicit change with `passwordChanged=true`.
  /// {@inheritDoc}
  public static final Logger LOGGER = LoggerFactory.getLogger(PinotAccessControlUserRestletResource.class);

  private final PinotHelixResourceManager _pinotHelixResourceManager;

  @Inject
  public PinotAccessControlUserRestletResource(PinotHelixResourceManager pinotHelixResourceManager) {
    _pinotHelixResourceManager = pinotHelixResourceManager;
  }

  @GET
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/users")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_USER)
  @ApiOperation(value = "List users in the cluster", notes = "User responses omit passwords.")
  public String listUsers() {
    try {
      ZkHelixPropertyStore<ZNRecord> propertyStore = _pinotHelixResourceManager.getPropertyStore();
      Map<String, UserConfig> allUserInfo = ZKMetadataProvider.getAllUserInfo(propertyStore);
      ObjectNode users = JsonUtils.newObjectNode();
      allUserInfo.forEach((name, user) -> users.set(name, userResponse(user)));
      return JsonUtils.newObjectNode().set("users", users).toString();
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.BAD_REQUEST, e);
    }
  }

  @GET
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/users/{username}")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.GET_USER)
  @ApiOperation(value = "Get a user in the cluster", notes = "User responses omit passwords.")
  public String getUser(@PathParam("username") String username,
      @ApiParam(value = "CONTROLLER|SERVER|BROKER", required = true) @QueryParam("component")
      String componentTypeStr) {
    try {
      ZkHelixPropertyStore<ZNRecord> propertyStore = _pinotHelixResourceManager.getPropertyStore();
      ComponentType componentType = Constants.validateComponentType(componentTypeStr);
      String usernameWithType = username + "_" + componentType.name();

      UserConfig userConfig = ZKMetadataProvider.getUserConfig(propertyStore, usernameWithType);
      return JsonUtils.newObjectNode().set(usernameWithType, userConfig != null ? userResponse(userConfig) : null)
          .toString();
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.BAD_REQUEST, e);
    }
  }

  private static ObjectNode userResponse(UserConfig userConfig) {
    return ((ObjectNode) userConfig.toJsonNode()).without(UserConfig.PASSWORD_KEY);
  }

  @POST
  @Produces(MediaType.APPLICATION_JSON)
  @Path("/users")
  @Authenticate(AccessType.CREATE)
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.CREATE_USER)
  @ApiOperation(value = "Add a user", notes = "Add a user")
  public SuccessResponse addUser(String userConfigStr) {
    // TODO introduce a table config ctor with json string.

    UserConfig userConfig;
    String username;
    try {
      userConfig = JsonUtils.stringToObject(userConfigStr, UserConfig.class);
      username = userConfig.getUserName();
      if (username.contains(".") || username.contains(" ")) {
        throw new IllegalStateException("Username: " + username + " containing '.' or space is not allowed");
      }
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.BAD_REQUEST, e);
    }
    try {
      _pinotHelixResourceManager.addUser(userConfig);
      return new SuccessResponse(
          "User " + userConfig.getUserName() + '_' + userConfig.getComponentType() + " has been successfully added!");
    } catch (Exception e) {
      if (e instanceof UserAlreadyExistsException) {
        throw new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.CONFLICT, e);
      } else {
        throw new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.BAD_REQUEST, e);
      }
    }
  }

  @DELETE
  @Path("/users/{username}")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.DELETE_USER)
  @Authenticate(AccessType.DELETE)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Delete a user", notes = "Delete a user")
  public SuccessResponse deleteUser(@PathParam("username") String username,
      @ApiParam(value = "CONTROLLER|SERVER|BROKER", required = true) @QueryParam("component")
      String componentTypeStr) {

    List<String> usersDeleted = new LinkedList<>();
    String usernameWithComponentType = username + "_" + componentTypeStr;

    try {

      boolean userExist = false;
      userExist = _pinotHelixResourceManager.hasUser(username, componentTypeStr);

      _pinotHelixResourceManager.deleteUser(usernameWithComponentType);
      if (userExist) {
        usersDeleted.add(username);
      }
      if (!usersDeleted.isEmpty()) {
        return new SuccessResponse("User: " + usernameWithComponentType + " has been successfully deleted");
      }
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.BAD_REQUEST, e);
    }

    throw new ControllerApplicationException(LOGGER, "User " + usernameWithComponentType + " does not exists",
        Response.Status.NOT_FOUND);
  }

  @PUT
  @Path("/users/{username}")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.UPDATE_USER)
  @Authenticate(AccessType.UPDATE)
  @Produces(MediaType.APPLICATION_JSON)
  @ApiOperation(value = "Update a user", notes = "The stored password is preserved unless passwordChanged is true.")
  public SuccessResponse updateUserConfig(@PathParam("username") String username,
      @ApiParam(value = "CONTROLLER|SERVER|BROKER", required = true) @QueryParam("component")
      String componentTypeStr,
      @QueryParam("passwordChanged") boolean passwordChanged, String userConfigString) {

    ComponentType componentType = Constants.validateComponentType(componentTypeStr);
    if (componentType == null) {
      throw new ControllerApplicationException(LOGGER, "Missing user component", Response.Status.BAD_REQUEST);
    }
    String usernameWithComponentType = username + "_" + componentType.name();
    String path = ZKMetadataProvider.constructPropertyStorePathForUserConfig(usernameWithComponentType);
    try {
      ZkHelixPropertyStore<ZNRecord> propertyStore = _pinotHelixResourceManager.getPropertyStore();
      ZNRecord current = ZKMetadataProvider.getZnRecord(propertyStore, path);
      if (current == null) {
        throw userNotFound(usernameWithComponentType);
      }
      UserConfig userConfig = parseUserUpdate(userConfigString, current, passwordChanged);
      if (!usernameWithComponentType.equals(userConfig.getUsernameWithComponent())) {
        throw new ControllerApplicationException(LOGGER,
            "Request user " + usernameWithComponentType + " does not match " + userConfig.getUsernameWithComponent()
                + " in the Request body", Response.Status.BAD_REQUEST);
      }
      // Helix returns false for a deletion, a stale version or a failed write.
      int expectedVersion = current.getVersion();
      if (!_pinotHelixResourceManager.updateUserConfig(userConfig, expectedVersion)) {
        Stat latest = propertyStore.getStat(path, AccessOption.PERSISTENT);
        if (latest == null) {
          throw userNotFound(usernameWithComponentType);
        }
        if (latest.getVersion() != expectedVersion) {
          throw new ControllerApplicationException(LOGGER,
              "User " + usernameWithComponentType + " changed. Reload and retry.", Response.Status.CONFLICT);
        }
        throw new ControllerApplicationException(LOGGER, "Could not update user " + usernameWithComponentType,
            Response.Status.INTERNAL_SERVER_ERROR);
      }
      return new SuccessResponse("User config update for " + usernameWithComponentType);
    } catch (ControllerApplicationException e) {
      throw e;
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, "Could not update user " + usernameWithComponentType,
          Response.Status.INTERNAL_SERVER_ERROR, e);
    }
  }

  private static ControllerApplicationException userNotFound(String usernameWithComponentType) {
    return new ControllerApplicationException(LOGGER, "Request user " + usernameWithComponentType + " does not exist",
        Response.Status.NOT_FOUND);
  }

  private static UserConfig parseUserUpdate(String userConfigString, ZNRecord current, boolean passwordChanged) {
    try {
      ObjectNode request = JsonUtils.stringToObject(userConfigString, ObjectNode.class);
      if (!passwordChanged) {
        request.put(UserConfig.PASSWORD_KEY, current.getSimpleField(UserConfig.PASSWORD_KEY));
      }
      UserConfig userConfig = JsonUtils.jsonNodeToObject(request, UserConfig.class);
      if (userConfig.getPermissions() != null && userConfig.getPermissions().stream().anyMatch(Objects::isNull)) {
        throw new IllegalArgumentException("Permissions must not contain null entries");
      }
      AccessControlUserConfigUtils.validateFineGrainedPermissions(userConfig.getFineGrainedPermissions());
      if (passwordChanged) {
        userConfig.setPassword(BcryptUtils.encrypt(userConfig.getPassword()));
      }
      return userConfig;
    } catch (Exception e) {
      throw new ControllerApplicationException(LOGGER, e.getMessage(), Response.Status.BAD_REQUEST, e);
    }
  }
}
