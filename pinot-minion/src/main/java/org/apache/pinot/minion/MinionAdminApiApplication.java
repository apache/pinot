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

import io.swagger.jaxrs.listing.SwaggerSerializers;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.helix.HelixManager;
import org.apache.pinot.common.swagger.SwaggerApiListingResource;
import org.apache.pinot.common.swagger.SwaggerSetupUtils;
import org.apache.pinot.common.utils.log.DummyLogFileServer;
import org.apache.pinot.common.utils.log.LocalLogFileServer;
import org.apache.pinot.common.utils.log.LogFileServer;
import org.apache.pinot.core.transport.ListenerConfig;
import org.apache.pinot.core.util.ListenerConfigUtil;
import org.apache.pinot.server.access.AccessControlFactory;
import org.apache.pinot.server.access.AdminApiAccessControlHandler;
import org.apache.pinot.server.access.AllowAllAccessFactory;
import org.apache.pinot.server.access.RequestMethodCaptureFilter;
import org.apache.pinot.server.access.ZkBasicAuthAccessFactory;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.plugin.PluginManager;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.PinotReflectionUtils;
import org.glassfish.grizzly.http.server.HttpServer;
import org.glassfish.jersey.internal.inject.AbstractBinder;
import org.glassfish.jersey.server.ResourceConfig;


/// Admin APP for Pinot Minion.
///
/// - Starts a http server.
/// - Sets up swagger.
public class MinionAdminApiApplication extends ResourceConfig {
  private static final String RESOURCE_PACKAGE = "org.apache.pinot.minion.api.resources";
  public static final String PINOT_CONFIGURATION = "pinotConfiguration";
  public static final String MINION_INSTANCE_ID = "minionInstanceId";

  public static final String START_TIME = "minionStartTime";

  private HttpServer _httpServer;
  private final boolean _useHttps;
  private final AccessControlFactory _accessControlFactory;

  public MinionAdminApiApplication(String instanceId, PinotConfiguration minionConf) {
    this(instanceId, minionConf, createAccessControlFactory(minionConf, null));
  }

  MinionAdminApiApplication(String instanceId, PinotConfiguration minionConf,
      AccessControlFactory accessControlFactory) {
    _accessControlFactory = accessControlFactory;
    packages(RESOURCE_PACKAGE);
    property(PINOT_CONFIGURATION, minionConf);
    _useHttps = Boolean.parseBoolean(minionConf.getProperty(CommonConstants.Minion.CONFIG_OF_SWAGGER_USE_HTTPS));
    Instant minionStartTime = Instant.now();
    register(new AbstractBinder() {
      @Override
      protected void configure() {
        bind(_accessControlFactory).to(AccessControlFactory.class);
        bind(instanceId).named(MINION_INSTANCE_ID);
        String loggerRootDir = minionConf.getProperty(CommonConstants.Minion.CONFIG_OF_LOGGER_ROOT_DIR);
        if (loggerRootDir != null) {
          bind(new LocalLogFileServer(loggerRootDir)).to(LogFileServer.class);
        } else {
          bind(new DummyLogFileServer()).to(LogFileServer.class);
        }
        bind(minionStartTime).named(START_TIME);
      }
    });

    register(RequestMethodCaptureFilter.class);
    register(MinionAdminApiAccessControlFilter.class);
    register(SwaggerApiListingResource.class);
    register(SwaggerSerializers.class);
  }

  static AccessControlFactory createAccessControlFactory(PinotConfiguration config, @Nullable HelixManager manager) {
    PinotConfiguration accessConfig = config.subset(CommonConstants.Minion.PREFIX_OF_CONFIG_OF_ACCESS_CONTROL);
    if (accessConfig.isEmpty()) {
      return new AllowAllAccessFactory();
    }
    String className = config.getProperty(CommonConstants.Minion.ACCESS_CONTROL_FACTORY_CLASS);
    if (className == null || className.isBlank()) {
      throw new IllegalArgumentException("Missing " + CommonConstants.Minion.ACCESS_CONTROL_FACTORY_CLASS);
    }
    AccessControlFactory factory;
    try {
      factory = PluginManager.get().createTypedInstance(className, AccessControlFactory.class);
    } catch (ReflectiveOperationException | ClassCastException e) {
      throw new IllegalArgumentException("Cannot create Minion access control factory: " + className, e);
    }
    // The Server ZK provider reads SERVER principals and cannot enforce a separate Minion policy.
    if (factory instanceof ZkBasicAuthAccessFactory) {
      throw new IllegalArgumentException("The Server ZooKeeper access control factory cannot authorize Minion users");
    }
    if (manager == null) {
      factory.init(accessConfig);
    } else {
      factory.init(accessConfig, manager);
    }
    return factory;
  }

  public void start(List<ListenerConfig> listenerConfigs) {
    _httpServer = ListenerConfigUtil.buildHttpServer(this, listenerConfigs);

    try {
      _httpServer.start();
    } catch (IOException e) {
      throw new RuntimeException("Failed to start http server", e);
    }
    PinotReflectionUtils.runWithLock(() ->
        SwaggerSetupUtils.setupSwagger("Minion", RESOURCE_PACKAGE, _useHttps, "/", _httpServer,
            handler -> new AdminApiAccessControlHandler(handler, _accessControlFactory)));
  }

  public void stop() {
    if (_httpServer != null) {
      _httpServer.shutdownNow();
    }
  }

  public HttpServer getHttpServer() {
    return _httpServer;
  }
}
