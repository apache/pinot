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
package org.apache.pinot.minion;

import io.netty.channel.ChannelHandlerContext;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import javax.annotation.Nullable;
import javax.ws.rs.client.Client;
import javax.ws.rs.client.ClientBuilder;
import javax.ws.rs.client.Invocation;
import javax.ws.rs.client.WebTarget;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.Response.Status;
import org.apache.pinot.common.auth.BasicAuthTokenUtils;
import org.apache.pinot.common.config.TlsConfig;
import org.apache.pinot.common.utils.ServiceStatus;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.FineGrainedAccessControl;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.core.transport.HttpServerThreadPoolConfig;
import org.apache.pinot.core.transport.ListenerConfig;
import org.apache.pinot.server.access.AccessControl;
import org.apache.pinot.server.access.BasicAuthAccessFactory;
import org.apache.pinot.server.access.ZkBasicAuthAccessFactory;
import org.apache.pinot.spi.auth.AuthorizationResult;
import org.apache.pinot.spi.auth.server.RequesterIdentity;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.testng.annotations.Test;

import static javax.ws.rs.HttpMethod.GET;
import static javax.ws.rs.HttpMethod.HEAD;
import static org.apache.pinot.spi.utils.CommonConstants.HTTP_PROTOCOL;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;


/// Exercises Minion authorization over HTTP. Each test owns its listener and service status registration.
public class MinionAdminApiAccessControlTest {
  private static final String PREFIX = "pinot.minion.admin.access.control.";
  private static final String ADMIN = BasicAuthTokenUtils.toBasicAuthToken("admin", "admin-password");
  private static final String READER = BasicAuthTokenUtils.toBasicAuthToken("reader", "reader-password");
  private static final String INVALID = BasicAuthTokenUtils.toBasicAuthToken("admin", "wrong-password");

  /// Adds a stateless action policy to the configured BasicAuth provider.
  public static class RestrictedAdminFactory extends BasicAuthAccessFactory {
    @Override
    public AccessControl create() {
      return new RestrictedAdmin(super.create());
    }
  }

  /// Immutable wrapper. Administrative and data grants remain with the underlying provider.
  private record RestrictedAdmin(AccessControl delegate) implements AccessControl, FineGrainedAccessControl {
    @Override
    public boolean isAuthorizedChannel(ChannelHandlerContext context) {
      return delegate.isAuthorizedChannel(context);
    }

    @Override
    public boolean hasDataAccess(RequesterIdentity identity, String tableName) {
      return delegate.hasDataAccess(identity, tableName);
    }

    @Override
    public AuthorizationResult authorizeAdminAccess(RequesterIdentity identity) {
      return delegate.authorizeAdminAccess(identity);
    }

    @Override
    public boolean hasAccess(HttpHeaders headers, TargetType targetType, String targetId, String action) {
      return !(targetType == TargetType.CLUSTER && targetId == null && Actions.Cluster.GET_APP_CONFIG.equals(action));
    }
  }

  @Test
  public void testActionDenialAppliesToAuthenticatedAdmin() {
    PinotConfiguration config = new PinotConfiguration(Map.of(
        PREFIX + "factory.class", RestrictedAdminFactory.class.getName(),
        PREFIX + "principals", "admin",
        PREFIX + "principals.admin.password", "admin-password",
        PREFIX + "principals.admin.permissions", "admin"));
    withMinion(config, target -> {
      assertStatus(target, GET, "/health", null, Status.OK);
      assertStatus(target, GET, "/appconfigs", null, Status.UNAUTHORIZED);
      assertStatus(target, GET, "/appconfigs", ADMIN, Status.FORBIDDEN);
      assertStatus(target, GET, "/uptime", ADMIN, Status.OK);
    });
  }

  @Test
  public void testAdminAccess() {
    PinotConfiguration config = new PinotConfiguration(Map.of(
        PREFIX + "factory.class", BasicAuthAccessFactory.class.getName(),
        PREFIX + "principals", "admin,reader",
        PREFIX + "principals.admin.password", "admin-password",
        PREFIX + "principals.admin.permissions", "admin",
        PREFIX + "principals.reader.password", "reader-password",
        PREFIX + "principals.reader.permissions", "read"));
    withMinion(config, target -> {
      assertStatus(target, GET, "/health", null, Status.OK);
      assertStatus(target, HEAD, "/health", null, Status.UNAUTHORIZED);
      assertStatus(target, HEAD, "/health", READER, Status.FORBIDDEN);
      assertStatus(target, HEAD, "/health", ADMIN, Status.OK);

      for (String path : List.of("/appconfigs", "/uptime", "/swaggerui-dist/index.html")) {
        assertStatus(target, GET, path, null, Status.UNAUTHORIZED);
        assertStatus(target, GET, path, INVALID, Status.UNAUTHORIZED);
        assertStatus(target, GET, path, READER, Status.FORBIDDEN);
        assertStatus(target, GET, path, ADMIN, Status.OK);
        // A successful request must not make cached content accessible to the next caller.
        assertStatus(target, GET, path, null, Status.UNAUTHORIZED);
      }
    });
  }

  @Test
  public void testDefaultAccess() {
    withMinion(new PinotConfiguration(), target -> {
      assertStatus(target, GET, "/appconfigs", null, Status.OK);
      assertStatus(target, GET, "/swaggerui-dist/index.html", null, Status.OK);
    });
  }

  @Test
  public void testInvalidConfigurationFailsClosed() {
    for (Map<String, Object> settings : List.<Map<String, Object>>of(
        Map.of(PREFIX + "principals", "admin"),
        Map.of(PREFIX + "factory.class", String.class.getName()),
        Map.of(PREFIX + "factory.class", ZkBasicAuthAccessFactory.class.getName()),
        Map.of(PREFIX + "factory.class", BasicAuthAccessFactory.class.getName(), PREFIX + "principals", "admin"))) {
      assertThrows(IllegalArgumentException.class,
          () -> new MinionAdminApiApplication("minion", new PinotConfiguration(settings)));
    }
  }

  private static void withMinion(PinotConfiguration config, Consumer<WebTarget> checks) {
    String instanceId = "Minion_" + UUID.randomUUID();
    MinionAdminApiApplication app = new MinionAdminApiApplication(instanceId, config);
    Client client = ClientBuilder.newClient();
    ServiceStatus.setServiceStatusCallback(instanceId, new ServiceStatus.LifecycleServiceStatusCallback(
        () -> false, () -> false));
    try {
      app.start(List.of(new ListenerConfig(HTTP_PROTOCOL, "127.0.0.1", 0, HTTP_PROTOCOL, new TlsConfig(),
          new HttpServerThreadPoolConfig(1, 2))));
      int port = app.getHttpServer().getListeners().iterator().next().getPort();
      checks.accept(client.target("http://127.0.0.1:" + port));
    } finally {
      client.close();
      app.stop();
      ServiceStatus.removeServiceStatusCallback(instanceId);
    }
  }

  private static void assertStatus(WebTarget target, String method, String path, @Nullable String token,
      Status expected) {
    Invocation.Builder request = target.path(path).request();
    if (token != null) {
      request.header(HttpHeaders.AUTHORIZATION, token);
    }
    try (Response response = request.method(method)) {
      assertEquals(response.getStatus(), expected.getStatusCode(), method + " " + path);
      if (expected == Status.UNAUTHORIZED) {
        assertEquals(response.getHeaderString(HttpHeaders.WWW_AUTHENTICATE), "Basic", path);
      }
    }
  }
}
