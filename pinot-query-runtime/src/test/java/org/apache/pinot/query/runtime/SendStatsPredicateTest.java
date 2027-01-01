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
package org.apache.pinot.query.runtime;

import java.util.List;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.NotificationContext;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.InstanceConfig;
import org.apache.pinot.common.version.PinotVersion;
import org.apache.pinot.spi.utils.CommonConstants;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Checks SAFE stats policy while disconnected configured brokers drain queries.
public class SendStatsPredicateTest {
  @Test
  public void testSafePolicyKeepsDrainingConfiguredBrokerIncompatible() {
    String cluster = "cluster";
    String server = "Server_localhost_9000";
    String broker = "Broker_localhost_8000";
    HelixManager manager = mock(HelixManager.class);
    HelixAdmin admin = mock(HelixAdmin.class);
    HelixDataAccessor accessor = mock(HelixDataAccessor.class);
    PropertyKey.Builder builder = new PropertyKey.Builder(cluster);
    when(manager.getClusterName()).thenReturn(cluster);
    when(manager.getClusterManagmentTool()).thenReturn(admin);
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    when(accessor.keyBuilder()).thenReturn(builder);
    when(admin.getInstancesInCluster(cluster)).thenReturn(List.of());
    when(accessor.getChildNames(builder.liveInstances())).thenReturn(List.of());
    SendStatsPredicate predicate = SendStatsPredicate.Mode.SAFE.create(manager);
    assertFalse(predicate.isSendStats());
    NotificationContext context = new NotificationContext(manager);
    context.setType(NotificationContext.Type.INIT);
    predicate.onInstanceConfigChange(List.of(), context);
    assertTrue(predicate.isSendStats(), "SAFE does not require a broker or server role to be present");

    InstanceConfig serverConfig = new InstanceConfig(server);
    serverConfig.getRecord().setSimpleField(CommonConstants.Helix.Instance.PINOT_VERSION_KEY, PinotVersion.VERSION);
    when(admin.getInstanceConfig(cluster, server)).thenReturn(serverConfig);
    when(admin.getInstancesInCluster(cluster)).thenReturn(List.of(server));
    when(accessor.getChildNames(builder.liveInstances())).thenReturn(List.of(server));
    context.setType(NotificationContext.Type.CALLBACK);
    predicate.onLiveInstanceChange(List.of(), context);
    assertTrue(predicate.isSendStats(), "SAFE accepts its own version, including a SNAPSHOT build");

    InstanceConfig brokerConfig = new InstanceConfig(broker);
    brokerConfig.getRecord().setSimpleField(CommonConstants.Helix.Instance.PINOT_VERSION_KEY, "1.3.0");
    when(admin.getInstanceConfig(cluster, broker)).thenReturn(brokerConfig);
    when(admin.getInstancesInCluster(cluster)).thenReturn(List.of(server, broker));
    when(accessor.getChildNames(builder.liveInstances())).thenReturn(List.of(server));
    // A new worker starts after the old broker disconnected, but before that broker finishes pending queries.
    predicate = SendStatsPredicate.Mode.SAFE.create(manager);
    context.setType(NotificationContext.Type.INIT);
    predicate.onInstanceConfigChange(List.of(), context);
    assertFalse(predicate.isSendStats(), "The configured old broker may still be draining requests");
    context.setType(NotificationContext.Type.CALLBACK);
    predicate.onLiveInstanceChange(List.of(), context);
    assertFalse(predicate.isSendStats(), "Disconnecting a broker does not prove its queries have finished");

    brokerConfig.getRecord().setSimpleField(CommonConstants.Helix.Instance.PINOT_VERSION_KEY, PinotVersion.VERSION);
    context.setPathChanged("/cluster/CONFIGS/PARTICIPANT/" + broker);
    predicate.onInstanceConfigChange(List.of(), context);
    assertTrue(predicate.isSendStats());
    brokerConfig.getRecord().setSimpleField(CommonConstants.Helix.Instance.PINOT_VERSION_KEY, "1.3.0");
    predicate.onInstanceConfigChange(List.of(), context);
    assertFalse(predicate.isSendStats());
    when(admin.getInstancesInCluster(cluster)).thenReturn(List.of(server));
    context.setIsChildChange(true);
    predicate.onInstanceConfigChange(List.of(), context);
    assertTrue(predicate.isSendStats(), "Removing the configured broker releases the compatibility gate");
    context.setType(NotificationContext.Type.FINALIZE);
    predicate.onLiveInstanceChange(List.of(), context);
    assertFalse(predicate.isSendStats());
  }
}
