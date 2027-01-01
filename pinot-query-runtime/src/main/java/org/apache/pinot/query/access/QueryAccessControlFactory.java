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
package org.apache.pinot.query.access;

import javax.annotation.Nullable;
import org.apache.pinot.spi.annotations.InterfaceAudience;
import org.apache.pinot.spi.annotations.InterfaceStability;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.plugin.PluginManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.apache.pinot.spi.utils.CommonConstants.Helix.CONFIG_OF_MULTI_STAGE_CHANNEL_ACCESS_CONTROL_FACTORY_CLASS;


@InterfaceAudience.Public
@InterfaceStability.Unstable
public abstract class QueryAccessControlFactory {
  private static final Logger LOGGER = LoggerFactory.getLogger(QueryAccessControlFactory.class);
  protected void init(PinotConfiguration configuration) {
  }

  public abstract QueryAccessControl create();

  /// Build a QueryAccessControlFactory from a `PinotConfiguration`.
  ///
  /// @param configuration Populated PinotConfiguration
  /// @return the initialized factory, or null only when channel access control was not configured
  /// @throws IllegalArgumentException if the configured factory cannot be loaded or initialized
  @Nullable
  public static QueryAccessControlFactory fromConfig(PinotConfiguration configuration) {
    String configuredClass = configuration.getProperty(CONFIG_OF_MULTI_STAGE_CHANNEL_ACCESS_CONTROL_FACTORY_CLASS);
    if (configuredClass == null) {
      LOGGER.info("No configured QueryAccessControlFactory. You can set {} to set one.",
          CONFIG_OF_MULTI_STAGE_CHANNEL_ACCESS_CONTROL_FACTORY_CLASS);
      return null;
    }
    try {
      QueryAccessControlFactory factory =
          PluginManager.get().createTypedInstance(configuredClass, QueryAccessControlFactory.class);
      factory.init(configuration);
      LOGGER.info("Built QueryAccessControlFactory from configured class {}", configuredClass);
      return factory;
    } catch (Exception ex) {
      throw new IllegalArgumentException(
          "Cannot initialize " + CONFIG_OF_MULTI_STAGE_CHANNEL_ACCESS_CONTROL_FACTORY_CLASS + ": " + configuredClass,
          ex);
    }
  }
}
