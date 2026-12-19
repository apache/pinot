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
package org.apache.pinot.controller.api.access;

import javax.annotation.Nullable;
import javax.ws.rs.core.HttpHeaders;
import org.apache.pinot.core.auth.FineGrainedAccessControl;
import org.apache.pinot.spi.annotations.InterfaceAudience;
import org.apache.pinot.spi.annotations.InterfaceStability;


@InterfaceAudience.Public
@InterfaceStability.Stable
public interface AccessControl extends FineGrainedAccessControl {
  String WORKFLOW_NONE = "NONE";
  String WORKFLOW_BASIC = "BASIC";

  /// Return whether the client has permission to the given table
  ///
  /// A `null` table name means the endpoint named no table — either it declares no table parameter, or the request
  /// omitted an optional one — so the request addresses the cluster rather than a table. Implementations must apply
  /// their cluster policy in that case; returning `true` for a `null` table name grants every cluster endpoint.
  /// Note that a caller-supplied query parameter only names the table when the endpoint declares it, so a table name
  /// appended to a cluster endpoint arrives here as `null`.
  ///
  /// @param tableName name of the table to be accessed, or `null` when the request names no table
  /// @param accessType type of the access
  /// @param httpHeaders HTTP headers containing requester identity
  /// @param endpointUrl the request url for which this access control is called
  /// @return whether the client has permission
  default boolean hasAccess(@Nullable String tableName, AccessType accessType, HttpHeaders httpHeaders,
      String endpointUrl) {
    return true;
  }

  /// Return whether the client has permission to access the endpoints with are not table level
  ///
  /// This is the cluster-wide gate. The request named no table, so it may reach state belonging to any table: grant it
  /// only to a principal whose authority spans the whole cluster, never to one scoped to a subset of tables. Granting
  /// it on a narrower scope is what made table-scoped users able to drive cluster endpoints in apache/pinot#14595.
  ///
  /// This overload is the one to implement the cluster policy in. Its default delegates to
  /// [#hasAccess(String, AccessType, HttpHeaders, String)] with a `null` table name, so an implementation that also
  /// routes a `null` table name back here must override both overloads — overriding only one leaves the two defaults
  /// delegating to each other.
  ///
  /// @param accessType type of the access
  /// @param httpHeaders HTTP headers
  /// @param endpointUrl the request url for which this access control is called
  /// @return whether the client has permission
  default boolean hasAccess(AccessType accessType, HttpHeaders httpHeaders, String endpointUrl) {
    return hasAccess(null, accessType, httpHeaders, endpointUrl);
  }

  /// Returns whether the authenticated requester is explicitly trusted to write the materialized view.
  /// The caller must also enforce the ordinary permissions for the operation on the destination table.
  default boolean canWriteMaterializedView(HttpHeaders httpHeaders, String tableNameWithType) {
    AccessControlUtils.logMissingMaterializedViewWritePolicy(getClass());
    return false;
  }

  /// Determines whether the controller filter protects only endpoints annotated with [Authenticate].
  ///
  /// Built-in resources declare an access type unless they are public or authorize the request themselves.
  /// When upgrading, providers that opt into annotation-only protection should check their grants for these
  /// operations. The filter also checks [org.apache.pinot.core.auth.Authorize] actions where present.
  ///
  /// @return `true` to protect only endpoints annotated with [Authenticate], `false` otherwise
  default boolean protectAnnotatedOnly() {
    return true;
  }

  /// Return workflow info for authenticating users. Not all workflows may be supported by the pinot UI implementation.
  ///
  /// @return workflow info for user authentication
  default AuthWorkflowInfo getAuthWorkflowInfo() {
    return new AuthWorkflowInfo(WORKFLOW_NONE);
  }

  /// Container for authentication workflow info for the Pinot UI. May be extended by implementations.
  ///
  /// Auth workflow info hold any configuration necessary to execute a UI workflow. We currently foresee supporting NONE
  /// (auth disabled) and BASIC (basic auth with username and password)
  class AuthWorkflowInfo {
    String _workflow;

    public AuthWorkflowInfo(String workflow) {
      _workflow = workflow;
    }

    public String getWorkflow() {
      return _workflow;
    }

    public void setWorkflow(String workflow) {
      _workflow = workflow;
    }
  }
}
