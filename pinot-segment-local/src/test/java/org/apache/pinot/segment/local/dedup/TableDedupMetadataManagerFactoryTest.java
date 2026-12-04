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
package org.apache.pinot.segment.local.dedup;

import com.google.common.collect.Lists;
import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.ExecutorService;
import org.apache.pinot.segment.local.data.manager.TableDataManager;
import org.apache.pinot.spi.config.table.DedupConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.CommonConstants.Server.Dedup;
import org.apache.pinot.spi.utils.Enablement;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


public class TableDedupMetadataManagerFactoryTest {
  private static boolean _customManagerInitialized;

  /// Test implementation that records class initialization.
  public static class CustomDedupMetadataManager extends ConcurrentMapTableDedupMetadataManager {
    static {
      _customManagerInitialized = true;
    }
  }

  private static class UnrelatedType {
    static {
      fail("An unrelated type must not be initialized");
    }
  }

  @Test
  public void testRejectsUnrelatedTypeBeforeInitialization() {
    DedupConfig config = new DedupConfig();
    config.setMetadataManagerClass(UnrelatedType.class.getName());
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("dedup")
        .setDedupConfig(config).build();
    RuntimeException error = expectThrows(RuntimeException.class, () -> TableDedupMetadataManagerFactory.create(
        new PinotConfiguration(), tableConfig, mock(Schema.class), mock(TableDataManager.class), null));
    assertEquals(error.getCause().getClass(), ClassCastException.class);
  }

  @Test
  public void testCreateForCustomManagerClass()
      throws IOException {
    DedupConfig config = new DedupConfig();
    config.setMetadataManagerClass(CustomDedupMetadataManager.class.getName());
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("dedup")
        .setDedupConfig(config).build();
    Schema schema = new Schema.SchemaBuilder().setSchemaName("dedup")
        .addSingleValueDimension("pk", FieldSpec.DataType.STRING).setPrimaryKeyColumns(List.of("pk")).build();

    assertFalse(_customManagerInitialized);
    try (TableDedupMetadataManager manager = TableDedupMetadataManagerFactory.create(new PinotConfiguration(),
        tableConfig, schema, mock(TableDataManager.class), null)) {
      assertEquals(manager.getClass(), CustomDedupMetadataManager.class);
      assertTrue(_customManagerInitialized);
    }
  }

  @Test
  public void testEnablePreload()
      throws IOException {
    DedupConfig dedupConfig = new DedupConfig();
    dedupConfig.setMetadataTTL(10);
    dedupConfig.setDedupTimeColumn("timeCol");
    dedupConfig.setPreload(Enablement.ENABLE);
    Schema schema = new Schema.SchemaBuilder()
        .setSchemaName("mytable")
        .addSingleValueDimension("myCol", FieldSpec.DataType.STRING)
        .setPrimaryKeyColumns(Lists.newArrayList("myCol"))
        .build();
    TableConfig tableConfig =
        new TableConfigBuilder(TableType.REALTIME).setTableName("mytable").setDedupConfig(dedupConfig).build();

    // Preloading is not enabled as there is no preloading thread.
    PinotConfiguration instanceDedupConfig = new PinotConfiguration();
    TableDataManager tableDataManager = mock(TableDataManager.class);
    when(tableDataManager.getTableDataDir()).thenReturn(new File("mytable"));
    when(tableDataManager.getSegmentPreloadExecutor()).thenReturn(null);
    verifyPreloadEnabled(instanceDedupConfig, tableConfig, schema, tableDataManager, false);

    // Enabled as enablePreload is true and there is preloading thread.
    tableDataManager = mock(TableDataManager.class);
    when(tableDataManager.getTableDataDir()).thenReturn(new File("mytable"));
    when(tableDataManager.getSegmentPreloadExecutor()).thenReturn(mock(ExecutorService.class));
    verifyPreloadEnabled(instanceDedupConfig, tableConfig, schema, tableDataManager, true);

    // Disabled via instance level config
    dedupConfig.setPreload(Enablement.DEFAULT);
    verifyPreloadEnabled(instanceDedupConfig, tableConfig, schema, tableDataManager, false);

    // Enabled via instance level config
    instanceDedupConfig.setProperty(Dedup.DEFAULT_ENABLE_PRELOAD, true);
    verifyPreloadEnabled(instanceDedupConfig, tableConfig, schema, tableDataManager, true);

    // Disabled via table level config override
    dedupConfig.setPreload(Enablement.DISABLE);
    instanceDedupConfig.setProperty(Dedup.DEFAULT_ENABLE_PRELOAD, false);
  }

  private void verifyPreloadEnabled(PinotConfiguration instanceDedupConfig, TableConfig tableConfig, Schema schema,
      TableDataManager tableDataManager, boolean expected)
      throws IOException {
    try (TableDedupMetadataManager tableDedupMetadataManager = TableDedupMetadataManagerFactory.create(
        instanceDedupConfig, tableConfig, schema, tableDataManager, null)) {
      assertEquals(tableDedupMetadataManager.getContext().isPreloadEnabled(), expected);
    }
  }
}
