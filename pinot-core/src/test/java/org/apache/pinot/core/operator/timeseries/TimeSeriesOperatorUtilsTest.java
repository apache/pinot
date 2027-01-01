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
package org.apache.pinot.core.operator.timeseries;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.data.table.Record;
import org.apache.pinot.core.data.table.Table;
import org.apache.pinot.core.operator.blocks.results.GroupByResultsBlock;
import org.apache.pinot.tsdb.spi.TimeBuckets;
import org.apache.pinot.tsdb.spi.series.BaseTimeSeriesBuilder;
import org.apache.pinot.tsdb.spi.series.TimeSeries;
import org.apache.pinot.tsdb.spi.series.TimeSeriesBlock;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;


public class TimeSeriesOperatorUtilsTest {
  private static final TimeBuckets TIME_BUCKETS = TimeBuckets.ofSeconds(0, Duration.ofSeconds(60), 2);

  /// "Aa" and "BB" have the same String hash, so their series share TimeSeries#hash. Both must reach the block.
  @Test
  public void testSeriesWithCollidingHashesAreAllKept() {
    assertEquals(TimeSeries.hash(new Object[]{"Aa"}), TimeSeries.hash(new Object[]{"BB"}));
    List<Record> records = new ArrayList<>();
    for (String tag : new String[]{"Aa", "BB", "Cc"}) {
      BaseTimeSeriesBuilder builder = mock(BaseTimeSeriesBuilder.class);
      when(builder.buildWithTagOverrides(any(), any())).thenReturn(
          new TimeSeries(tag, null, TIME_BUCKETS, new Double[]{1.0, 2.0}, List.of("tag"), new Object[]{tag}));
      records.add(new Record(new Object[]{tag, builder}));
    }
    Table table = mock(Table.class);
    when(table.iterator()).thenReturn(records.iterator());
    GroupByResultsBlock resultsBlock = mock(GroupByResultsBlock.class);
    when(resultsBlock.getNumRows()).thenReturn(records.size());
    when(resultsBlock.getTable()).thenReturn(table);
    when(resultsBlock.getDataSchema()).thenReturn(new DataSchema(new String[]{"tag", "series"},
        new ColumnDataType[]{ColumnDataType.STRING, ColumnDataType.OBJECT}));

    TimeSeriesBlock block = TimeSeriesOperatorUtils.buildTimeSeriesBlock(TIME_BUCKETS, resultsBlock, Map.of());

    List<String> ids = new ArrayList<>();
    block.getSeriesMap().values().forEach(list -> list.forEach(series -> ids.add(series.getId())));
    ids.sort(null);
    assertEquals(ids, List.of("Aa", "BB", "Cc"));
    assertEquals(block.getSeriesMap().get(TimeSeries.hash(new Object[]{"Aa"})).size(), 2);
  }
}
