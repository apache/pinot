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
package org.apache.pinot.tools.service;

import java.io.File;
import java.nio.file.Files;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.evaluator.GroovyFunctionEvaluator;
import org.apache.pinot.common.utils.ZkStarter;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.spi.services.ServiceRole;
import org.apache.pinot.spi.utils.NetUtils;
import org.testng.annotations.Test;

import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class PinotServiceManagerTest {

  /// The service manager holds the monitor of the controller while it stops, and Helix delivers a last cluster config
  /// callback from another thread meanwhile.
  @Test
  public void testStopController()
      throws Exception {
    File dataDir = Files.createTempDirectory("PinotServiceManagerTest").toFile();
    ZkStarter.ZookeeperInstance zookeeper = ZkStarter.startLocalZkServer(NetUtils.findOpenPort());
    try {
      PinotServiceManager serviceManager =
          new PinotServiceManager(zookeeper.getZkUrl(), "PinotServiceManagerTest", -1);
      String instanceId = serviceManager.startRole(ServiceRole.CONTROLLER, Map.of(
          ControllerConf.CONTROLLER_HOST, "localhost",
          ControllerConf.CONTROLLER_PORT, NetUtils.findOpenPort(),
          ControllerConf.DATA_DIR, dataDir.getPath()));
      expectThrows(IllegalStateException.class,
          () -> GroovyFunctionEvaluator.parseGroovyScript("Groovy({6 * 7})"));

      CompletableFuture<Boolean> stopped = new CompletableFuture<>();
      Thread thread = new Thread(() -> stopped.complete(serviceManager.stopPinotInstanceById(instanceId)));
      thread.setDaemon(true);
      thread.start();
      assertTrue(stopped.get(60, TimeUnit.SECONDS));
      assertNull(serviceManager.getInstanceStatus(instanceId));
      GroovyFunctionEvaluator.parseGroovyScript("Groovy({6 * 7})");
    } finally {
      ZkStarter.stopLocalZkServer(zookeeper);
      FileUtils.deleteQuietly(dataDir);
    }
  }
}
