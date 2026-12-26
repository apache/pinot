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
package org.apache.pinot.broker.api;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;
import javax.ws.rs.core.HttpHeaders;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.FineGrainedAccessControl;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.spi.annotations.InterfaceAudience;
import org.apache.pinot.spi.annotations.InterfaceStability;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.auth.BasicAuthorizationResultImpl;
import org.apache.pinot.spi.auth.TableAuthorizationResult;
import org.apache.pinot.spi.auth.TableRowColAccessResult;
import org.apache.pinot.spi.auth.TableRowColAccessResultImpl;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;


@InterfaceAudience.Public
@InterfaceStability.Stable
public interface AccessControl extends FineGrainedAccessControl {
  /// First-step access control when processing broker requests. Decides whether request is allowed to acquire resources
  /// for further processing. Request may still be rejected at table-level later on.
  /// The default implementation is kept to have backward compatibility with the existing implementations
  /// @param requesterIdentity requester identity
  ///
  /// @return `true` if authorized, `false` otherwise
  @Deprecated
  default boolean hasAccess(RequesterIdentity requesterIdentity) {
    return true;
  }

  /// First-step access control when processing broker requests. Decides whether request is allowed to acquire resources
  /// for further processing. Request may still be rejected at table-level later on.
  /// The default implementation returns a [BasicAuthorizationResultImpl] with the result of the hasAccess() of
  /// the implementation
  ///
  /// @param requesterIdentity requester identity
  ///
  /// @return `AuthorizationResult` with the result of the access control check
  default AuthorizationResult authorize(RequesterIdentity requesterIdentity) {
    return new BasicAuthorizationResultImpl(hasAccess(requesterIdentity));
  }

  /// Fine-grained access control on parsed broker request. May check table, column, permissions, etc.
  /// The default implementation is kept to have backward compatibility with the existing implementations
  /// @param requesterIdentity requester identity
  /// @param brokerRequest broker request (incl query)
  ///
  /// @return `true` if authorized, `false` otherwise
  @Deprecated
  default boolean hasAccess(RequesterIdentity requesterIdentity, BrokerRequest brokerRequest) {
    throw new UnsupportedOperationException(
        "Both hasAccess() and authorize() are not implemented . Do implement authorize() method for new "
            + "implementations.");
  }

  /// Verify access control on parsed broker request. May check table, column, permissions, etc.
  /// The default implementation returns a [BasicAuthorizationResultImpl] with the result of the hasAccess() of
  /// the implementation
  ///
  /// @param requesterIdentity requester identity
  /// @param brokerRequest broker request (incl query)
  ///
  /// @return `AuthorizationResult` with the result of the access control check
  default AuthorizationResult authorize(RequesterIdentity requesterIdentity, BrokerRequest brokerRequest) {
    return new BasicAuthorizationResultImpl(hasAccess(requesterIdentity, brokerRequest));
  }

  /// Fine-grained access control on pinot tables.
  /// The default implementation is kept to have backward compatibility with the existing implementations
  ///
  /// @param requesterIdentity requester identity
  /// @param tables Set of pinot tables used in the query. Table name can be with or without tableType.
  ///
  /// @return `true` if authorized, `false` otherwise
  @Deprecated
  default boolean hasAccess(RequesterIdentity requesterIdentity, Set<String> tables) {
    throw new UnsupportedOperationException(
        "Both hasAccess() and authorize() are not implemented . Do implement authorize() method for new "
            + "implementations.");
  }

  /// Verify access control on pinot tables.
  /// The default implementation returns a [TableAuthorizationResult] with the result of the hasAccess() of the
  /// implementation
  ///
  /// @param requesterIdentity requester identity
  /// @param tables Set of pinot tables used in the query. Table name can be with or without tableType.
  ///
  /// @return `TableAuthorizationResult` with the result of the access control check
  default TableAuthorizationResult authorize(RequesterIdentity requesterIdentity, Set<String> tables) {
    // Taking all tables when hasAccess Failed , to not break existing implementations
    // It will say all tables names failed AuthZ even only some failed AuthZ - which is same as just boolean output
    return hasAccess(requesterIdentity, tables) ? TableAuthorizationResult.success()
        : new TableAuthorizationResult(tables);
  }

  /// Authenticates the caller and authorizes cluster-wide schema and table config reads for compilation validation.
  /// The default delegates to the existing broker and fine-grained checks. Implementations that restrict access
  /// by table without enforcing cluster actions must override this method to enforce their table scope.
  default AuthorizationResult authorizeCatalogRead(RequesterIdentity requesterIdentity, HttpHeaders httpHeaders) {
    AuthorizationResult result = authorize(requesterIdentity);
    if (!result.hasAccess()) {
      return result;
    }
    // Some plugins verify credentials in the table check even when no tables are supplied.
    try {
      result = authorize(requesterIdentity, Set.of());
    } catch (UnsupportedOperationException e) {
      return new BasicAuthorizationResultImpl(false, "The broker access control does not support the table check");
    }
    if (!result.hasAccess()) {
      return result;
    }
    result = authorize(httpHeaders, TargetType.CLUSTER, null, Actions.Cluster.GET_SCHEMA);
    if (!result.hasAccess()) {
      return result;
    }
    return authorize(httpHeaders, TargetType.CLUSTER, null, Actions.Cluster.GET_TABLE_CONFIG);
  }

  /// Authorizes the physical OFFLINE tables read by the single-stage `LOOKUP` function.
  default TableAuthorizationResult authorizeLookupTables(RequesterIdentity requesterIdentity,
      Set<String> offlineTableNames) {
    return authorizePhysicalTables(requesterIdentity, offlineTableNames);
  }

  /// Authorizes the exact physical sources selected by a broker on behalf of the caller.
  default TableAuthorizationResult authorizePhysicalTables(RequesterIdentity requesterIdentity, Set<String> tables) {
    return authorize(requesterIdentity, tables);
  }

  /// Authorizes access to the routing information for the table selected by a SQL debug request.
  /// Existing providers can continue to handle this action through the fine-grained check.
  default boolean hasAccessToSqlRouting(RequesterIdentity requesterIdentity, HttpHeaders httpHeaders,
      String tableName) {
    return hasAccess(httpHeaders, TargetType.TABLE, tableName, Actions.Table.GET_ROUTING_TABLE);
  }

  /// Returns whether a row-level filter applies to the physical OFFLINE target of an authorized `LOOKUP`.
  default boolean hasLookupTableRowFilters(RequesterIdentity requesterIdentity, String offlineTableName) {
    return hasPhysicalTableRowFilters(requesterIdentity, offlineTableName);
  }

  /// Checks both names of a routed physical source. An unreadable policy also requires enforcement.
  default boolean hasPhysicalTableRowFilters(RequesterIdentity requesterIdentity, String tableName) {
    String rawTableName = TableNameBuilder.extractRawTableName(tableName);
    return !getRowFiltersForLogicalScan(requesterIdentity, tableName).map(List::isEmpty).orElse(false)
        || (!rawTableName.equals(tableName)
            && !getRowFiltersForLogicalScan(requesterIdentity, rawTableName).map(List::isEmpty).orElse(false));
  }

  /// Verifies that the requester can delete rows from the table with a SQL `DELETE` statement. The broker calls it
  /// once the requester passed, in this order: [#authorize(RequesterIdentity)], [#authorize(RequesterIdentity, Set)]
  /// with the table as its only element (the WHERE clause of the statement reads it), the fine-grained
  /// `Actions.Table#QUERY` and `Actions.Table#DELETE_ROWS` actions on the table name, and `Actions.Table#DELETE_ROWS`
  /// on its raw name when the name has a type suffix. After this method allows it, the broker checks that no
  /// row-level security filter applies to the table.
  ///
  /// [#authorize(RequesterIdentity, BrokerRequest)] is not called, since a `DELETE` is not a broker request: table
  /// restrictions that an implementation only applies in that overload are not consulted, and must be applied again
  /// here.
  ///
  /// Denied by default, so that an access control written before `DELETE` existed does not let everyone who can query
  /// a table delete its rows: the fine-grained checks allow every action by default, so they cannot tell such an
  /// access control from one that allows deleting rows. Implementations that allow it override this method.
  ///
  /// @param requesterIdentity requester identity
  /// @param httpHeaders headers of the request
  /// @param tableName table the statement deletes rows from, qualified with its database, in the case the table is
  ///                  defined with, and with a type suffix if the statement named one
  /// @return `AuthorizationResult` with the result of the access control check
  default AuthorizationResult authorizeDeleteRows(RequesterIdentity requesterIdentity,
      @Nullable HttpHeaders httpHeaders, String tableName) {
    return new BasicAuthorizationResultImpl(false, "The access control of the broker does not allow deleting rows");
  }

  /// Whether every principal can read every row and column of all of these tables. A true result guarantees that
  /// the provider cannot impose table, row, or column restrictions on these names. Providers with mutable policy
  /// or unknown status must return false. A raw name includes all physical tables it can resolve to.
  /// The current refresh principal's grants cannot establish this guarantee for future readers of a materialized view.
  default boolean allowsUnrestrictedTableReads(Set<String> tableNames) {
    return false;
  }

  /// Authorizes a multi-stage materialized view refresh, first for the destination alone and then for the
  /// destination and the sources of the compiled and physical plans. Regular query authorization still applies.
  /// An override must authenticate the requester, authorize complete source reads and ensure that publishing the
  /// result cannot expose data to readers whose source access is more restricted. A refresh marker is not a grant.
  default boolean canRefreshMaterializedView(RequesterIdentity identity, String viewTableName, Set<String> tableNames) {
    return allowsUnrestrictedTableReads(tableNames);
  }

  /// Returns RLS/CLS filters for a particular table. By default, there are no RLS/CLS filters on any table.
  /// @param requesterIdentity requested identity
  /// @param table Table used in the query. Table name can be with or without tableType.
  /// @return [TableRowColAccessResult] with the result of the access control check
  default TableRowColAccessResult getRowColFilters(RequesterIdentity requesterIdentity, String table) {
    return TableRowColAccessResultImpl.unrestricted();
  }

  /// Looks up row filters for one exact name after the logical scan's sources have been authorized.
  /// An empty list means there is no policy at that name. An empty [Optional] means a policy is configured
  /// but cannot be read, so the caller must reject the scan. Lookup failures must also reject the scan.
  /// Providers whose filter lookup hides policies for ungranted names must override this method.
  default Optional<List<String>> getRowFiltersForLogicalScan(RequesterIdentity requesterIdentity, String exactName) {
    return Optional.of(getRowColFilters(requesterIdentity, exactName).getRLSFilters().orElse(List.of()));
  }

  /// Applies the same table and action checks before storing a cursor and on subsequent reads.
  /// Stored results cannot be rewritten with the current requester's row filters.
  static AuthorizationResult authorizeCursorTables(AccessControl accessControl, @Nullable RequesterIdentity requester,
      @Nullable HttpHeaders headers, Set<String> tables, Set<String> logicalTables, Set<String> physicalTables,
      boolean rowFiltersEnabled) {
    TableAuthorizationResult result = accessControl.authorize(requester, tables);
    if (!result.hasAccess()) {
      return result;
    }
    for (String table : tables) {
      if (!accessControl.authorize(headers, TargetType.TABLE, table, Actions.Table.QUERY).hasAccess()
          || (rowFiltersEnabled && !logicalTables.contains(table) && hasRowFilters(accessControl, requester, table))) {
        return new BasicAuthorizationResultImpl(false, "Permission denied.");
      }
    }
    if (!physicalTables.isEmpty()) {
      result = accessControl.authorizePhysicalTables(requester, physicalTables);
      if (!result.hasAccess()) {
        return result;
      }
      for (String table : physicalTables) {
        if (!accessControl.authorize(headers, TargetType.TABLE, table, Actions.Table.QUERY).hasAccess()
            || (rowFiltersEnabled && accessControl.hasPhysicalTableRowFilters(requester, table))) {
          return new BasicAuthorizationResultImpl(false, "Permission denied.");
        }
      }
    }
    if (rowFiltersEnabled) {
      for (String table : logicalTables) {
        if (!accessControl.getRowFiltersForLogicalScan(requester, table).map(List::isEmpty).orElse(false)) {
          return new BasicAuthorizationResultImpl(false, "Permission denied.");
        }
      }
    }
    return result;
  }

  /// Checks for row filters on a table the caller has already been authorized to access. For a typed table, also
  /// check its raw name when authorized. Some providers only return filters for names the caller can access.
  static boolean hasRowFilters(AccessControl accessControl, RequesterIdentity requesterIdentity, String tableName) {
    if (hasRowFilters(accessControl.getRowColFilters(requesterIdentity, tableName))) {
      return true;
    }
    String rawTableName = TableNameBuilder.extractRawTableName(tableName);
    return !rawTableName.equals(tableName)
        && accessControl.authorize(requesterIdentity, Set.of(rawTableName)).hasAccess()
        && hasRowFilters(accessControl.getRowColFilters(requesterIdentity, rawTableName));
  }

  private static boolean hasRowFilters(TableRowColAccessResult filters) {
    return !filters.getRLSFilters().orElse(List.of()).isEmpty();
  }
}
