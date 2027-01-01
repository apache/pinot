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
package org.apache.pinot.server.starter.helix;

import java.util.HashMap;
import java.util.Map;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.utils.CommonConstants.Server.CONFIG_OF_INSTANCE_DATA_DIR_FAIL_ON_MISSING;
import static org.apache.pinot.spi.utils.CommonConstants.Server.CONFIG_OF_INSTANCE_ID;
import static org.apache.pinot.spi.utils.CommonConstants.Server.INSTANCE_DATA_MANAGER_CONFIG_PREFIX;
import static org.apache.pinot.spi.utils.CommonConstants.Server.INSTANCE_ID;
import static org.assertj.core.api.Assertions.assertThat;


public class HelixInstanceDataManagerConfigTest {

  @Test
  public void testInstanceDataDirFailOnMissingConfig()
      throws ConfigurationException {
    PinotConfiguration serverConfig = new PinotConfiguration(Map.of(CONFIG_OF_INSTANCE_ID, "testInstance"));
    assertThat(new HelixInstanceDataManagerConfig(serverConfig.subset(INSTANCE_DATA_MANAGER_CONFIG_PREFIX))
        .shouldFailOnMissingInstanceDataDir())
        .isFalse();

    serverConfig.setProperty(CONFIG_OF_INSTANCE_DATA_DIR_FAIL_ON_MISSING, "true");
    assertThat(new HelixInstanceDataManagerConfig(serverConfig.subset(INSTANCE_DATA_MANAGER_CONFIG_PREFIX))
        .shouldFailOnMissingInstanceDataDir())
        .isTrue();
  }

  @Test
  public void testTierConfigsWithMultipleTiers() throws ConfigurationException {
    Map<String, Object> props = new HashMap<>();
    props.put(INSTANCE_ID, "testInstance");
    props.put("tierConfigs.tierNames", "tier1,tier2");
    props.put("tierConfigs.tier1.storage", "local");
    props.put("tierConfigs.tier1.compression", "gzip");
    props.put("tierConfigs.tier2.storage", "remote");
    props.put("tierConfigs.tier2.compression", "lz4");
    props.put("tierConfigs.tier2.client", "s3");

    PinotConfiguration pinotConfiguration = new PinotConfiguration(props);
    HelixInstanceDataManagerConfig config = new HelixInstanceDataManagerConfig(pinotConfiguration);

    Map<String, Map<String, String>> tierConfigs = config.getTierConfigs();
    assertThat(tierConfigs).hasSize(2);

    assertThat(tierConfigs.get("tier1")).isEqualTo(Map.of("storage", "local", "compression", "gzip"));
    assertThat(tierConfigs.get("tier2"))
        .isEqualTo(Map.of("storage", "remote", "compression", "lz4", "client", "s3"));
  }

  @Test
  public void testDefaultTierConfigsWithNoSpecificTiers() throws ConfigurationException {
    Map<String, Object> props = new HashMap<>();
    props.put(INSTANCE_ID, "testInstance");
    // Set default tier configs but no specific tiers
    props.put("defaultTierConfigs.storage", "s3");
    props.put("defaultTierConfigs.compression", "gzip");

    // No tier names specified
    PinotConfiguration pinotConfiguration = new PinotConfiguration(props);
    HelixInstanceDataManagerConfig config = new HelixInstanceDataManagerConfig(pinotConfiguration);

    Map<String, Map<String, String>> tierConfigs = config.getTierConfigs();
    // tier will get the default value
    Map<String, String> tier1Config = tierConfigs.get("tier1");
    assertThat(tier1Config)
        .containsEntry("storage", "s3")
        .containsEntry("compression", "gzip");
  }

  @Test
  public void testDefaultTierConfigsAppliedToAllTiers() throws ConfigurationException {
    Map<String, Object> props = new HashMap<>();
    props.put(INSTANCE_ID, "testInstance");
    // Set default tier configs that should apply to all tiers
    props.put("defaultTierConfigs.storage", "s3");
    props.put("defaultTierConfigs.compression", "gzip");

    // Define two tiers
    props.put("tierConfigs.tierNames", "hotTier,coldTier");
    // hotTier has no specific configs - should get only defaults
    // coldTier overrides one default and adds a new property
    props.put("tierConfigs.coldTier.compression", "lz4"); // override default
    props.put("tierConfigs.coldTier.tag", "remote"); // additional property

    PinotConfiguration pinotConfiguration = new PinotConfiguration(props);
    HelixInstanceDataManagerConfig config = new HelixInstanceDataManagerConfig(pinotConfiguration);

    Map<String, Map<String, String>> tierConfigs = config.getTierConfigs();
    assertThat(tierConfigs).hasSize(2);

    // hotTier should have all default configs
    assertThat(tierConfigs.get("hotTier")).isEqualTo(Map.of("storage", "s3", "compression", "gzip"));

    // coldTier should have defaults + overrides + additional properties
    Map<String, String> coldTierConfig = tierConfigs.get("coldTier");
    assertThat(coldTierConfig)
        .containsEntry("storage", "s3") // from default
        .containsEntry("compression", "lz4") // overridden
        .containsEntry("tag", "remote") // additional
        .hasSize(3);
  }
}
