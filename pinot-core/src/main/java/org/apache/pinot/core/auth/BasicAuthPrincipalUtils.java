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
package org.apache.pinot.core.auth;

import com.google.common.base.Preconditions;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.utils.config.AccessControlUserConfigUtils;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.auth.BasicAuthorizationResultImpl;
import org.apache.pinot.spi.config.user.AccessType;
import org.apache.pinot.spi.config.user.UserConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Utility for extracting and constructing BasicAuth principals
/// from configuration and user metadata, including permissions,
/// table access rules, and row-level security (RLS) filters.
public final class BasicAuthPrincipalUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(BasicAuthPrincipalUtils.class);
  private static final String PASSWORD = "password";
  private static final String PERMISSIONS = "permissions";
  private static final String TABLES = "tables";
  private static final String EXCLUDE_TABLES = "excludeTables";
  private static final String ALL = "*";
  private static final String RLS_FILTER = "rls";

  private BasicAuthPrincipalUtils() {
    // left blank
  }

  /// Parse a pinot configuration namespace for access control settings, e.g. "controller.admin.access.control
  /// .principals".
  ///
  /// ```
  /// Example:
  /// my.prefix.access.control.principals=admin123,user456
  /// my.prefix.access.control.principals.admin123.password=verysecret
  /// my.prefix.access.control.principals.user456.password=kindasecret
  /// my.prefix.access.control.principals.user456.tables=stuff,lessImportantStuff
  /// my.prefix.access.control.principals.user456.permissions=read,update
  /// ```
  ///
  /// @param configuration pinot configuration
  /// @param prefix configuration namespace
  /// @return list of BasicAuthPrincipals
  public static List<BasicAuthPrincipal> extractBasicAuthPrincipals(PinotConfiguration configuration, String prefix) {
    String principalNames = configuration.getProperty(prefix);
    Preconditions.checkArgument(StringUtils.isNotBlank(principalNames), "must provide principals");

    return Arrays.stream(principalNames.split(",")).map(rawName -> {
      String name = rawName.trim();
      Preconditions.checkArgument(StringUtils.isNotBlank(name), "%s is not a valid name", name);

      String password = configuration.getProperty(prefix + "." + name + "." + PASSWORD);
      Preconditions.checkArgument(StringUtils.isNotBlank(password), "must provide a password for %s", name);

      Set<String> tables = extractSet(configuration, prefix + "." + name + "." + TABLES);
      Set<String> excludeTables = extractSet(configuration, prefix + "." + name + "." + EXCLUDE_TABLES);
      Set<String> permissions = extractSet(configuration, prefix + "." + name + "." + PERMISSIONS);

      // Extract RLS filters
      Map<String, List<String>> tableRlsFilters = new HashMap<>(); // Changed to Map<String, List<String>>
      if (!tables.isEmpty()) {
        for (String tableName : tables) {
          String rlsFilterKey = prefix + "." + name + "." + tableName + "." + RLS_FILTER;
          String csvRlsFilters = configuration.getProperty(rlsFilterKey); // This is a CSV string

          if (StringUtils.isNotBlank(csvRlsFilters)) {
            List<String> rlsFilterList = Arrays.stream(csvRlsFilters.split(",")).map(String::trim)
                .filter(StringUtils::isNotBlank) // Ensure individual filters are not blank
                .collect(Collectors.toList());
            if (!rlsFilterList.isEmpty()) {
              tableRlsFilters.put(tableName, rlsFilterList);
            }
          }
        }
      }

      return new BasicAuthPrincipal(name, BasicAuthTokenUtils.toBasicAuthToken(name, password),
          tables, excludeTables, permissions, tableRlsFilters);
    }).collect(Collectors.toList());
  }

  public static List<ZkBasicAuthPrincipal> extractBasicAuthPrincipals(List<UserConfig> userConfigList) {
    return userConfigList.stream().map(BasicAuthPrincipalUtils::extractBasicAuthPrincipal)
        .collect(Collectors.toList());
  }

  public static ZkBasicAuthPrincipal extractBasicAuthPrincipal(UserConfig user) {
    String name = user.getUserName().trim();
    Preconditions.checkArgument(StringUtils.isNotBlank(name), "%s is not a valid username", name);
    String password = user.getPassword().trim();
    Preconditions.checkArgument(StringUtils.isNotBlank(password), "must provide a password for %s", name);
    String component = user.getComponentType().toString();
    String role = user.getRoleType().toString();

    Set<String> tables = Optional.ofNullable(user.getTables())
        .orElseGet(() -> List.of())
        .stream().collect(Collectors.toSet());
    Set<String> excludeTables = Optional.ofNullable(user.getExcludeTables())
        .orElseGet(() -> List.of())
        .stream().collect(Collectors.toSet());
    Set<String> permissions = Optional.ofNullable(user.getPermissions())
        .orElseGet(() -> List.of())
        .stream().map(Object::toString)
        .collect(Collectors.toSet());
    List<String> fineGrainedPermissionList = user.getFineGrainedPermissions();
    AccessControlUserConfigUtils.validateFineGrainedPermissions(fineGrainedPermissionList);
    Set<String> fineGrainedPermissions =
        fineGrainedPermissionList == null ? Set.of() : new HashSet<>(fineGrainedPermissionList);
    //todo: Handle RLS filters properly
    return new ZkBasicAuthPrincipal(name,
        BasicAuthTokenUtils.toBasicAuthToken(name, password), password, component, role,
        tables, excludeTables, permissions, fineGrainedPermissions, Map.of());
  }

  /// Rejects a malformed cached account without logging its configuration or credentials.
  public static Optional<ZkBasicAuthPrincipal> tryExtractBasicAuthPrincipal(UserConfig user) {
    try {
      return Optional.of(extractBasicAuthPrincipal(user));
    } catch (RuntimeException e) {
      LOGGER.warn("Failed to construct a BasicAuth principal from a cached user config due to {}",
          e.getClass().getSimpleName());
      return Optional.empty();
    }
  }

  /// Authorizes a principal to delete rows from a table. Shared by the file-based and the ZooKeeper broker basic auth
  /// (`BasicAuthAccessControlFactory`, `ZkBasicAuthAccessControlFactory`), which differ only in how they match the
  /// table: each looks the principal up and matches the table its own way, then passes the outcome as `hasTable`, so
  /// that the two deny with the same messages.
  ///
  /// Denied when the principal is missing (the credentials did not resolve to one), when `hasTable` is false, or
  /// when the principal is not explicitly granted the `DELETE` permission, see
  /// [BasicAuthPrincipal#hasExplicitPermission(String)]: a principal without a permission list, which
  /// [BasicAuthPrincipal#hasPermission(String)] grants everything, may not delete rows.
  ///
  /// @param principal principal the credentials of the caller resolved to, or null when they did not resolve to one
  /// @param tableName name of the table, as the caller gave it, for the failure message
  /// @param hasTable whether the principal has access to the table, as the caller matched it
  /// @return the authorization result, with the reason when denied
  public static AuthorizationResult authorizeDeleteRows(@Nullable BasicAuthPrincipal principal, String tableName,
      boolean hasTable) {
    if (principal == null) {
      return new BasicAuthorizationResultImpl(false, "Missing or invalid credentials");
    }
    if (!hasTable) {
      return new BasicAuthorizationResultImpl(false,
          "Principal: " + principal.getName() + " does not have access to table: " + tableName);
    }
    if (!principal.hasExplicitPermission(AccessType.DELETE.name())) {
      return new BasicAuthorizationResultImpl(false,
          "Principal: " + principal.getName() + " is not granted the DELETE permission");
    }
    return BasicAuthorizationResultImpl.success();
  }

  private static Set<String> extractSet(PinotConfiguration configuration, String key) {
    String input = configuration.getProperty(key);
    if (StringUtils.isNotBlank(input) && !ALL.equals(input)) {
      return Arrays.stream(input.split(",")).map(String::trim).collect(Collectors.toSet());
    }
    return Set.of();
  }
}
