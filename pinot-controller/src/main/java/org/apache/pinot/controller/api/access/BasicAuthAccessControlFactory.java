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

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.ws.rs.core.HttpHeaders;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.core.auth.BasicAuthPrincipal;
import org.apache.pinot.core.auth.BasicAuthPrincipalUtils;
import org.apache.pinot.spi.env.PinotConfiguration;


/// Basic Authentication based on http headers. Configured via the "controller.admin.access.control" family of
/// properties.
///
/// ```
/// Example:
/// controller.admin.access.control.principals=admin123,user456
/// controller.admin.access.control.principals.admin123.password=verysecret
/// controller.admin.access.control.principals.user456.password=kindasecret
/// controller.admin.access.control.principals.user456.tables=stuff,lessImportantStuff
/// controller.admin.access.control.principals.user456.permissions=read,update
/// ```
///
/// Setting `tables` or `excludeTables` scopes a principal to those tables and withholds every endpoint that names no
/// table, because such a request is cluster-wide. `*` means unrestricted, as does omitting the key. A principal used
/// as a service identity — realtime segment completion, minion task callbacks — must therefore be left unrestricted.
/// Set `controller.admin.access.control.materializedViewWriterPrincipals` to the comma-separated names of
/// authenticated principals trusted to publish managed materialized views.
///
/// When upgrading, instance and cluster UI views that read ZooKeeper require an unrestricted principal with an
/// explicit `GetZnode` grant. For a read-only operator, set
/// `controller.admin.access.control.principals.<name>.permissions=read,GetZnode`. A nonempty list also replaces the
/// default CRUD wildcard: include each other operation the principal still needs. Grant raw reads only to operators
/// trusted with unredacted cluster metadata.
public class BasicAuthAccessControlFactory implements AccessControlFactory {
  private static final String PREFIX = "controller.admin.access.control.principals";

  private static final String HEADER_AUTHORIZATION = "Authorization";

  private AccessControl _accessControl;

  @Override
  public void init(PinotConfiguration configuration) {
    _accessControl = new BasicAuthAccessControl(configuration,
        BasicAuthPrincipalUtils.extractBasicAuthPrincipals(configuration, PREFIX));
  }

  @Override
  public AccessControl create() {
    return _accessControl;
  }

  /// Access Control using header-based basic http authentication
  private static class BasicAuthAccessControl extends BaseBasicAuthAccessControl<BasicAuthPrincipal> {
    private final Map<String, BasicAuthPrincipal> _token2principal;

    public BasicAuthAccessControl(PinotConfiguration configuration, Collection<BasicAuthPrincipal> principals) {
      super(configuration);
      _token2principal = principals.stream().collect(Collectors.toMap(BasicAuthPrincipal::getToken, p -> p));
    }

    @Override
    protected Optional<BasicAuthPrincipal> getPrincipal(HttpHeaders headers) {
      if (headers == null) {
        return Optional.empty();
      }

      List<String> authHeaders = headers.getRequestHeader(HEADER_AUTHORIZATION);
      if (authHeaders == null) {
        return Optional.empty();
      }

      return authHeaders.stream().map(BasicAuthTokenUtils::normalizeBase64Token)
          .map(_token2principal::get)
          .filter(Objects::nonNull).findFirst();
    }
  }
}
