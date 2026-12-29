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
package org.apache.pinot.core.util.trace;

import java.util.Map;
import java.util.Set;


/// The main class of the child JVMs that [ContinuousJfrStarterTest] starts. A fresh JVM has no JFR repository
/// directory until a recording to disk starts, and its working directory is not the dump path.
///
/// Arguments: the instance ID, then `exit` or `disable`.
/// - `exit`: starts a recording to disk with `dumpOnExit=true`, closes the starter in a shutdown hook as the Pinot
///   components do, and exits.
/// - `disable`: starts a recording in memory, then disables it through the cluster config.
public final class ContinuousJfrChildMain {
  private ContinuousJfrChildMain() {
  }

  public static void main(String[] args) {
    ContinuousJfrStarter starter = new ContinuousJfrStarter(args[0]);
    if (args[1].equals("exit")) {
      starter.onChange(Set.of(), Map.of("pinot.jfr.enabled", "true", "pinot.jfr.dumpOnExit", "true"));
      Runtime.getRuntime().addShutdownHook(new Thread(starter::close));
    } else {
      starter.onChange(Set.of(), Map.of("pinot.jfr.enabled", "true", "pinot.jfr.toDisk", "false"));
      starter.onChange(Set.of("pinot.jfr.enabled"), Map.of("pinot.jfr.enabled", "false"));
    }
    if (!starter.isRunning() && args[1].equals("exit")) {
      throw new IllegalStateException("The recording did not start");
    }
  }
}
