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
package org.apache.pinot.plugin.minion.tasks;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pinot.common.metrics.MinionMetrics;
import org.apache.pinot.minion.event.DefaultMinionTaskObserverStorageManager;
import org.apache.pinot.minion.event.MinionProgressObserver;


public class MinionTaskTestUtils {

  private MinionTaskTestUtils() {
  }

  public static MinionProgressObserver getMinionProgressObserver() {
    MinionProgressObserver progressObserver = new MinionProgressObserver();
    progressObserver.init(DefaultMinionTaskObserverStorageManager.getDefaultInstance());
    return progressObserver;
  }

  /// Replaces the process-global [MinionMetrics] and returns the previous instance, which the caller must restore.
  /// Executors read the instance when they are constructed. [MinionMetrics#register] only replaces the NOOP instance,
  /// so tests that need a mock swap the holder directly; this is the only place that reflects on it.
  public static MinionMetrics setMinionMetrics(MinionMetrics minionMetrics)
      throws ReflectiveOperationException {
    Field field = MinionMetrics.class.getDeclaredField("MINION_METRICS_INSTANCE");
    field.setAccessible(true);
    @SuppressWarnings("unchecked")
    AtomicReference<MinionMetrics> holder = (AtomicReference<MinionMetrics>) field.get(null);
    return holder.getAndSet(minionMetrics);
  }
}
