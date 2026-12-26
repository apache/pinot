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

import java.util.Collection;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiPredicate;
import javax.annotation.Nullable;
import javax.ws.rs.NotAuthorizedException;
import javax.ws.rs.core.HttpHeaders;
import org.apache.commons.lang3.StringUtils;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.api.AccessControl;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.config.provider.AccessControlUserCache;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.utils.BcryptUtils;
import org.apache.pinot.core.auth.BasicAuthPrincipal;
import org.apache.pinot.core.auth.BasicAuthPrincipalUtils;
import org.apache.pinot.core.auth.ZkBasicAuthPrincipal;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.auth.BasicAuthorizationResultImpl;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.config.user.AccessType;
import org.apache.pinot.spi.config.user.UserConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;


/// Zookeeper Basic Authentication based on Pinot Controller UI.
/// The user role has been distinguished by user and admin. Only admin can have access to the
/// user console page in Pinot controller UI. And admin can change user info (table permission/
/// number of tables/password etc.) or add/delete user without restarting your Pinot clusters,
/// and these changes happen immediately.
/// Users Configuration store in Helix Zookeeper and encrypted user password via Bcrypt Encryption Algorithm.
///
/// Users query the tables they have access to, matched by raw table name. Deleting rows with a SQL `DELETE` also
/// requires the `DELETE` permission, granted explicitly: unlike on the controller, where a user without permissions
/// has them all, a user without permissions does not delete rows through the broker.
public class ZkBasicAuthAccessControlFactory extends AccessControlFactory {

  private AccessControl _accessControl;

  public ZkBasicAuthAccessControlFactory() {
    // left blank
  }

  @Override
  public void init(PinotConfiguration configuration, ZkHelixPropertyStore<ZNRecord> propertyStore) {
    _accessControl = new BasicAuthAccessControl(new AccessControlUserCache(propertyStore));
  }

  @Override
  public AccessControl create() {
    return _accessControl;
  }

  /// Access Control using header-based basic http authentication
  private static class BasicAuthAccessControl implements AccessControl {
    private final AccessControlUserCache _userCache;

    public BasicAuthAccessControl(AccessControlUserCache userCache) {
      _userCache = userCache;
    }

    @Override
    public AuthorizationResult authorize(RequesterIdentity requesterIdentity) {
      return authorize(requesterIdentity, (BrokerRequest) null);
    }

    @Override
    public AuthorizationResult authorize(RequesterIdentity requesterIdentity, BrokerRequest brokerRequest) {
      if (brokerRequest == null || !brokerRequest.isSetQuerySource() || !brokerRequest.getQuerySource()
          .isSetTableName()) {
        return authorize(requesterIdentity, Set.of());
      }

      return authorize(requesterIdentity, Set.of(brokerRequest.getQuerySource().getTableName()));
    }

    @Override
    public TableAuthorizationResult authorize(RequesterIdentity requesterIdentity, Set<String> tables) {
      return authorizeTables(requesterIdentity, tables,
          (principal, table) -> principal.hasTable(TableNameBuilder.extractRawTableName(table)));
    }

    @Override
    public TableAuthorizationResult authorizePhysicalTables(RequesterIdentity requesterIdentity, Set<String> tables) {
      return authorizeTables(requesterIdentity, tables, BasicAuthPrincipal::hasPhysicalTable);
    }

    @Override
    public boolean hasAccessToSqlRouting(RequesterIdentity requesterIdentity, HttpHeaders httpHeaders,
        String tableName) {
      return authorizePhysicalTables(requesterIdentity, Set.of(tableName)).hasAccess();
    }

    private TableAuthorizationResult authorizeTables(RequesterIdentity requesterIdentity, Set<String> tables,
        BiPredicate<BasicAuthPrincipal, String> hasTableAccess) {
      Optional<ZkBasicAuthPrincipal> principalOpt = getPrincipalAuth(requesterIdentity);
      if (!principalOpt.isPresent()) {
        throw new NotAuthorizedException("Basic");
      }
      if (tables == null || tables.isEmpty()) {
        return TableAuthorizationResult.success();
      }

      ZkBasicAuthPrincipal principal = principalOpt.get();
      Set<String> failedTables = new HashSet<>();
      for (String table : tables) {
        if (!hasTableAccess.test(principal, table)) {
          failedTables.add(table);
        }
      }
      if (failedTables.isEmpty()) {
        return TableAuthorizationResult.success();
      }
      return new TableAuthorizationResult(failedTables);
    }

    @Override
    public AuthorizationResult authorizeCatalogRead(RequesterIdentity requesterIdentity, HttpHeaders httpHeaders) {
      ZkBasicAuthPrincipal principal = getPrincipalAuth(requesterIdentity)
          .orElseThrow(() -> new NotAuthorizedException("Basic"));
      return new BasicAuthorizationResultImpl(
          principal.hasUnrestrictedTableAccess() && principal.hasPermission(AccessType.READ.name()));
    }

    @Override
    public AuthorizationResult authorizeDeleteRows(RequesterIdentity requesterIdentity,
        @Nullable HttpHeaders httpHeaders, String tableName) {
      ZkBasicAuthPrincipal principal = getPrincipalAuth(requesterIdentity).orElse(null);
      // The table is matched by raw name, as for queries
      return BasicAuthPrincipalUtils.authorizeDeleteRows(principal, tableName,
          principal != null && principal.hasTable(TableNameBuilder.extractRawTableName(tableName)));
    }

    private Optional<ZkBasicAuthPrincipal> getPrincipalAuth(RequesterIdentity requesterIdentity) {
      Collection<String> tokens = extractAuthorizationTokens(requesterIdentity);
      if (tokens == null || tokens.isEmpty()) {
        return Optional.empty();
      }

      for (String token : tokens) {
        String username = BasicAuthTokenUtils.extractUsername(token);
        String password = BasicAuthTokenUtils.extractPassword(token);

        if (StringUtils.isEmpty(username) || StringUtils.isEmpty(password)) {
          continue;
        }

        UserConfig userConfig = _userCache.getBrokerUserConfigForUsername(username);
        if (userConfig == null) {
          continue;
        }

        Optional<ZkBasicAuthPrincipal> principal = BasicAuthPrincipalUtils.tryExtractBasicAuthPrincipal(userConfig);
        // A user config can change while credentials are being verified.
        if (principal.isPresent() && passwordMatches(principal.get(), password)
            && _userCache.getBrokerUserConfigForUsername(username) == userConfig) {
          return principal;
        }
      }
      return Optional.empty();
    }

    private boolean passwordMatches(ZkBasicAuthPrincipal principal, String password) {
      return BcryptUtils.checkpwWithCache(
          password,
          principal.getPassword(),
          _userCache.getUserPasswordAuthCache());
    }
  }
}
