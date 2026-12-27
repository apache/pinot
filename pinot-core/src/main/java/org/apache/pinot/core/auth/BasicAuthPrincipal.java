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

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;


/// Container object for basic auth principal
public class BasicAuthPrincipal {
  private final String _name;
  private final String _token;
  private final Set<String> _tables;
  private final Set<String> _excludeTables;
  private final Set<String> _permissions;
  private final Set<String> _explicitPermissions;
  //key: table name, val: list of RLS filters applicable for that table.
  private final Map<String, List<String>> _rlsFilters;

  public BasicAuthPrincipal(String name, String token, Set<String> tables, Set<String> excludeTables,
      Set<String> permissions) {
    this(name, token, tables, excludeTables, permissions, null);
  }

  public BasicAuthPrincipal(String name, String token, Set<String> tables, Set<String> excludeTables,
      Set<String> permissions, Map<String, List<String>> rlsFilters) {
    this(name, token, tables, excludeTables, permissions, permissions, rlsFilters);
  }

  public BasicAuthPrincipal(String name, String token, Set<String> tables, Set<String> excludeTables,
      Set<String> permissions, Set<String> explicitPermissions, Map<String, List<String>> rlsFilters) {
    _name = name;
    _token = token;
    // Copied because hasUnrestrictedTableAccess() gates cluster-level authorization off these sets: a caller that
    // retained and later cleared its own set would silently widen this principal to unrestricted scope. Copied
    // permissively rather than with Set.copyOf, which rejects null elements — a user record stored in ZooKeeper can
    // carry a null table name, and the broker and server rebuild every principal on each request, so one malformed
    // record would otherwise fail authentication for every user.
    _tables = copyOfNullable(tables);
    _excludeTables = copyOfNullable(excludeTables);
    _permissions = permissions.stream().map(s -> s.toLowerCase()).collect(Collectors.toSet());
    _explicitPermissions = Stream.concat(_permissions.stream(), explicitPermissions.stream())
        .map(s -> s.toLowerCase()).collect(Collectors.toSet());
    _rlsFilters = rlsFilters;
  }

  private static Set<String> copyOfNullable(@Nullable Set<String> values) {
    return values == null ? Set.of() : Collections.unmodifiableSet(new HashSet<>(values));
  }

  public String getName() {
    return _name;
  }

  public String getToken() {
    return _token;
  }

  public boolean hasTable(String tableName) {
    return isTableIncluded(tableName) && isTableNotExcluded(tableName);
  }

  /// Checks both grant names for the same physical OFFLINE table. A denial on either name takes precedence.
  public boolean hasLookupTable(String offlineTableName) {
    return hasPhysicalTable(offlineTableName);
  }

  /// A grant on the raw table covers either type. An exclusion on the physical or raw name takes precedence.
  public boolean hasPhysicalTable(String tableName) {
    return (isTableIncluded(tableName) || isTableIncluded(TableNameBuilder.extractRawTableName(tableName)))
        && isTableNotExcluded(tableName);
  }

  /// Returns whether this principal is scoped to every table, i.e. it carries neither an allow-list nor an
  /// exclude-list. Access control implementations use this to decide requests that name no table, so the return value
  /// must satisfy: `true` implies [#hasTable(String)] holds for every table name. A subclass that narrows table scope
  /// by any other means — in particular by overriding [#hasTable(String)] — must override this method to match, or it
  /// will report unrestricted scope while denying individual tables.
  ///
  /// Table lists are the signal rather than [ZkBasicAuthPrincipal]'s `RoleType`. The static factory has no role, both
  /// controller factories share this check, and an ADMIN that also carries an allow-list is still scoped. Granting
  /// cluster access by role would let that principal reach cluster state outside the list. The bootstrapped admin
  /// is bootstrapped with a null `UserConfig#getTables()`, which normalizes to an empty set here, so
  /// `RoleType.ADMIN` without a table list still passes.
  public boolean hasUnrestrictedTableAccess() {
    return _tables.isEmpty() && _excludeTables.isEmpty();
  }

  private boolean isTableIncluded(String tableName) {
    return _tables.isEmpty() || _tables.contains(tableName);
  }

  /// The `excludeTables` list holds raw table names, so a name with a type suffix is also checked by its raw name:
  /// with `excludeTables=[t]`, `t_OFFLINE` is excluded as `t` is, and a type suffix cannot bypass an excluded table.
  /// The raw-name lookup only runs for a typed name: a principal without exclusions returns at once, and a raw name
  /// is already covered by the first lookup, so neither pays for the suffix strip or the second lookup.
  private boolean isTableNotExcluded(String tableName) {
    if (_excludeTables.isEmpty()) {
      return true;
    }
    if (_excludeTables.contains(tableName)) {
      return false;
    }
    // extractRawTableName returns the name itself when it carries no type suffix, so the second lookup is skipped for
    // raw names without an extra suffix scan
    String rawTableName = TableNameBuilder.extractRawTableName(tableName);
    return rawTableName.equals(tableName) || !_excludeTables.contains(rawTableName);
  }

  public boolean hasPermission(String permission) {
    return _permissions.isEmpty() || _permissions.contains(permission.toLowerCase());
  }

  /// Returns whether the general permission was explicitly assigned, without applying the legacy empty-set wildcard.
  public boolean hasExplicitPermission(String permission) {
    return _permissions.contains(permission.toLowerCase());
  }

  /// Returns whether an action was explicitly granted by the general or fine-grained permission list.
  public boolean hasExplicitActionPermission(String action) {
    return _explicitPermissions.contains(action.toLowerCase());
  }

  /// Gets the Row-Level Security (RLS) filter configured for the given table.
  /// The RLS filter is applied only if the user has access to the table
  /// (as determined by [#hasTable(String)]).
  ///
  /// @param tableName The name of the table.
  /// @return An [java.util.Optional] containing the RLS filter string if configured for this principal and table,
  /// otherwise [java.util.Optional#empty()].
  public Optional<List<String>> getRLSFilters(String tableName) {
    return Optional.ofNullable(_rlsFilters.get(tableName));
  }

  @Override
  public String toString() {
    return "BasicAuthPrincipal{"
        + "_name='" + _name + '\''
        + ", _token='" + _token + '\''
        + ", _tables=" + _tables + '\''
        + ", _permissions=" + _permissions + '\''
        + ",_rlsFilters=" + _rlsFilters
        + '}';
  }
}
