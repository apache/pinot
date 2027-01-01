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
package org.apache.pinot.segment.local.upsert;

import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


/// Test helpers for upsert.
public final class UpsertTestUtils {
  private UpsertTestUtils() {
  }

  /// Returns a mock table data manager with the instance config that the upsert metadata manager reads server settings
  /// from, such as whether to sync snapshots.
  public static TableDataManager mockTableDataManager() {
    TableDataManager tableDataManager = mock(TableDataManager.class);
    when(tableDataManager.getInstanceDataManagerConfig()).thenReturn(mock(InstanceDataManagerConfig.class));
    return tableDataManager;
  }
}
