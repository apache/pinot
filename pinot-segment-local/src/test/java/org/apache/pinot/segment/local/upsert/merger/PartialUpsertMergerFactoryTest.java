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
package org.apache.pinot.segment.local.upsert.merger;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


public class PartialUpsertMergerFactoryTest {
  private static boolean _customMergerInitialized;

  /// Test implementation that records class initialization.
  public static class CustomPartialUpsertMerger extends PartialUpsertColumnarMerger {
    static {
      _customMergerInitialized = true;
    }

    public CustomPartialUpsertMerger(List<String> primaryKeyColumns, List<String> comparisonColumns,
        UpsertConfig upsertConfig) {
      super(primaryKeyColumns, comparisonColumns, upsertConfig);
    }
  }

  private static class UnrelatedType {
    static {
      fail("An unrelated type must not be initialized");
    }
  }

  @Test
  public void testRejectsUnrelatedTypeBeforeInitialization() {
    UpsertConfig config = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    config.setPartialUpsertMergerClass(UnrelatedType.class.getName());
    RuntimeException error = expectThrows(RuntimeException.class,
        () -> PartialUpsertMergerFactory.getPartialUpsertMerger(List.of("pk"), List.of("ts"), config));
    assertEquals(error.getCause().getClass(), ClassCastException.class);
  }

  @Test
  public void testGetCustomPartialUpsertMerger() {
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("pk", FieldSpec.DataType.STRING)
        .addSingleValueDimension("field1", FieldSpec.DataType.LONG).addMetric("field2", FieldSpec.DataType.LONG)
        .addDateTime("hoursSinceEpoch", FieldSpec.DataType.LONG, "1:HOURS:EPOCH", "1:HOURS")
        .setPrimaryKeyColumns(Arrays.asList("pk")).build();

    UpsertConfig upsertConfig = new UpsertConfig(UpsertConfig.Mode.PARTIAL);
    Map<String, UpsertConfig.Strategy> partialUpsertStrategies = new HashMap<>();
    partialUpsertStrategies.put("field1", UpsertConfig.Strategy.OVERWRITE);
    upsertConfig.setPartialUpsertStrategies(partialUpsertStrategies);
    upsertConfig.setDefaultPartialUpsertStrategy(UpsertConfig.Strategy.IGNORE);
    upsertConfig.setPartialUpsertMergerClass(CustomPartialUpsertMerger.class.getName());

    assertFalse(_customMergerInitialized);
    PartialUpsertMerger partialUpsertMerger =
        PartialUpsertMergerFactory.getPartialUpsertMerger(schema.getPrimaryKeyColumns(),
            List.of("hoursSinceEpoch"), upsertConfig);

    assertEquals(partialUpsertMerger.getClass(), CustomPartialUpsertMerger.class);
    assertTrue(_customMergerInitialized);
  }
}
