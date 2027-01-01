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
package org.apache.pinot.segment.local.segment.index.loader.defaultcolumn;

import java.util.Map;
import org.apache.pinot.segment.local.segment.creator.impl.stats.AbstractColumnStatisticsCollector;
import org.apache.pinot.segment.local.segment.creator.impl.stats.MapColumnPreIndexStatsCollector;
import org.apache.pinot.segment.spi.creator.StatsCollectorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


/// A MAP column added to existing segments holds the default map on every document, and its statistics are collected
/// from the map once. A forward index creator sizes and lays out the column from them, so they must be those segment
/// creation collects for a column holding the map on every document.
public class ConstantMapStatsCollectorTest {
  private static final String COLUMN = "attrs";
  private static final int NUM_DOCS = 5;

  @DataProvider(name = "defaults")
  public Object[][] defaults() {
    return new Object[][]{{Map.of()}, {Map.of("k1", "a", "k2", "bc", "k3", "d,e")}};
  }

  @Test(dataProvider = "defaults")
  public void testMatchesCollectingTheMapOnEveryDocument(Map<String, Object> value) {
    Schema schema = new Schema.SchemaBuilder().setSchemaName("testTable").build();
    schema.addField(new ComplexFieldSpec(COLUMN, DataType.MAP, true,
        Map.of(ComplexFieldSpec.KEY_FIELD, new DimensionFieldSpec(ComplexFieldSpec.KEY_FIELD, DataType.STRING, true),
            ComplexFieldSpec.VALUE_FIELD,
            new DimensionFieldSpec(ComplexFieldSpec.VALUE_FIELD, DataType.STRING, true))));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    StatsCollectorConfig statsCollectorConfig = new StatsCollectorConfig(tableConfig, schema, null);

    MapColumnPreIndexStatsCollector expected = new MapColumnPreIndexStatsCollector(COLUMN, statsCollectorConfig);
    for (int i = 0; i < NUM_DOCS; i++) {
      expected.collect(value);
    }
    expected.seal();
    BaseDefaultColumnHandler.ConstantMapStatsCollector actual =
        new BaseDefaultColumnHandler.ConstantMapStatsCollector(COLUMN, statsCollectorConfig, value, NUM_DOCS);

    assertEquals(actual.getTotalDocs(), expected.getTotalDocs());
    assertEquals(actual.getTotalNumberOfEntries(), expected.getTotalNumberOfEntries());
    assertEquals(actual.getAllKeyFrequencies(), expected.getAllKeyFrequencies());
    assertEquals(actual.getCardinality(), expected.getCardinality());
    assertEquals(actual.getUniqueValuesSet(), expected.getUniqueValuesSet());
    assertEquals(actual.getMinValue(), expected.getMinValue());
    assertEquals(actual.getMaxValue(), expected.getMaxValue());
    assertEquals(actual.getLengthOfShortestElement(), expected.getLengthOfShortestElement());
    assertEquals(actual.getLengthOfLongestElement(), expected.getLengthOfLongestElement());
    assertEquals(actual.getMaxRowLengthInBytes(), expected.getMaxRowLengthInBytes());
    assertEquals(actual.getMaxNumberOfMultiValues(), expected.getMaxNumberOfMultiValues());
    assertEquals(actual.isSorted(), expected.isSorted());
    for (String key : expected.getAllKeyFrequencies().keySet()) {
      AbstractColumnStatisticsCollector expectedKeyStatistics = expected.getKeyStatistics(key);
      AbstractColumnStatisticsCollector actualKeyStatistics = actual.getKeyStatistics(key);
      assertEquals(actualKeyStatistics.getCardinality(), expectedKeyStatistics.getCardinality(), key);
      assertEquals(actualKeyStatistics.getMinValue(), expectedKeyStatistics.getMinValue(), key);
      assertEquals(actualKeyStatistics.getMaxValue(), expectedKeyStatistics.getMaxValue(), key);
      assertEquals(actualKeyStatistics.getLengthOfLongestElement(), expectedKeyStatistics.getLengthOfLongestElement(),
          key);
    }
  }
}
