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
package org.apache.pinot.queries;

import java.io.File;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.core.operator.query.DictionaryBasedDistinctOperator;
import org.apache.pinot.core.operator.query.NonScanBasedAggregationOperator;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImpl;
import org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImplTestUtils;
import org.apache.pinot.segment.local.realtime.converter.RealtimeSegmentConverter;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Dictionary-only query plans (DISTINCT, MIN/MAX, DISTINCTCOUNT) read every dictionary id, so a consuming segment
/// that repairs a row whose forward write failed must not leave a dictionary value that no document holds. A repair
/// is kept only when every value the failed row added to the dictionary is still referenced; otherwise the segment
/// goes terminal and is replaced by the committed copy instead of being sealed locally.
///
/// Not thread-safe: the methods share the queried segment field, and TestNG runs them sequentially.
public class RepairedRowDictionaryQueriesTest extends BaseQueriesTest {
  private static final File INDEX_DIR = new File(FileUtils.getTempDirectory(), "RepairedRowDictionaryQueriesTest");
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String INT_COLUMN = "intColumn";
  private static final String TIME_COLUMN = "ts";
  private static final String SEGMENT_NAME = "testTable__0__0__20261215T0000Z";

  private IndexSegment _indexSegment;

  @Override
  protected String getFilter() {
    return "";
  }

  @Override
  protected IndexSegment getIndexSegment() {
    return _indexSegment;
  }

  @Override
  protected List<IndexSegment> getIndexSegments() {
    return List.of(_indexSegment);
  }

  @AfterMethod
  public void tearDown() {
    _indexSegment = null;
    FileUtils.deleteQuietly(INDEX_DIR);
  }

  @Test
  public void testRepairOfKnownValueKeepsDictionaryPlansExact()
      throws Exception {
    Schema schema = createSchema();
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName(RAW_TABLE_NAME)
        .setTimeColumnName(TIME_COLUMN).setSortedColumn(INT_COLUMN).build();
    MutableSegmentImpl mutableSegment = MutableSegmentImplTestUtils.createMutableSegmentImpl(schema, Set.of(),
        Set.of(), Set.of(INT_COLUMN), false, false, true);
    ImmutableSegment immutableSegment = null;
    try {
      mutableSegment.index(createRow(7, 1000L), null);
      mutableSegment.index(createRow(42, 2000L), null);
      // 42 is already in the dictionary, so replacing it with the default leaves no unreferenced dictionary value.
      MutableSegmentImplTestUtils.failNextForwardIndexWrite(mutableSegment, INT_COLUMN);
      mutableSegment.index(createRow(42, 3000L), null);
      assertEquals(mutableSegment.getNumDocsIndexed(), 3);

      _indexSegment = mutableSegment;
      assertDictionaryPlansMatchDocuments();

      File outputDir = new File(INDEX_DIR, "sealed");
      SegmentZKPropsConfig zkProps = new SegmentZKPropsConfig();
      zkProps.setStartOffset("0");
      zkProps.setEndOffset("3");
      new RealtimeSegmentConverter(mutableSegment, zkProps, outputDir.getAbsolutePath(), schema, RAW_TABLE_NAME,
          tableConfig, SEGMENT_NAME, true).build(SegmentVersion.v3);
      immutableSegment = ImmutableSegmentLoader.load(new File(outputDir, SEGMENT_NAME), ReadMode.mmap);
      assertTrue(immutableSegment.getSegmentMetadata().getColumnMetadataFor(INT_COLUMN).isSorted());
      _indexSegment = immutableSegment;
      assertDictionaryPlansMatchDocuments();
    } finally {
      if (immutableSegment != null) {
        immutableSegment.destroy();
      }
      mutableSegment.destroy();
    }
  }

  @Test
  public void testRepairOfFirstSeenValueIsRejected()
      throws Exception {
    MutableSegmentImpl mutableSegment = MutableSegmentImplTestUtils.createMutableSegmentImpl(createSchema(), Set.of(),
        Set.of(), Set.of(INT_COLUMN), false, false, true);
    try {
      mutableSegment.index(createRow(7, 1000L), null);
      // The failed row adds 42 to the dictionary; replacing it with the default would leave 42 with no document.
      MutableSegmentImplTestUtils.failNextForwardIndexWrite(mutableSegment, INT_COLUMN);
      expectThrows(RuntimeException.class, () -> mutableSegment.index(createRow(42, 2000L), null));
      assertEquals(mutableSegment.getLastIndexingOutcome(), MutableSegmentImpl.IndexingOutcome.REJECTED);
      assertTrue(mutableSegment.hasUnrecoverableIndexingFailure());
      assertEquals(mutableSegment.getNumDocsIndexed(), 1);
    } finally {
      mutableSegment.destroy();
    }
  }

  private void assertDictionaryPlansMatchDocuments() {
    String distinctQuery = "SELECT DISTINCT intColumn FROM testTable LIMIT 10";
    assertTrue(getOperator(distinctQuery) instanceof DictionaryBasedDistinctOperator);
    Set<Integer> distinctValues = new HashSet<>();
    for (Object[] row : getBrokerResponse(distinctQuery).getResultTable().getRows()) {
      distinctValues.add((Integer) row[0]);
    }
    assertEquals(distinctValues, Set.of(Integer.MIN_VALUE, 7, 42));

    String aggregationQuery = "SELECT MIN(intColumn), MAX(intColumn), DISTINCTCOUNT(intColumn) FROM testTable";
    assertTrue(getOperator(aggregationQuery) instanceof NonScanBasedAggregationOperator);
    Object[] aggregates = getBrokerResponse(aggregationQuery).getResultTable().getRows().get(0);
    assertEquals(((Number) aggregates[0]).intValue(), Integer.MIN_VALUE);
    assertEquals(((Number) aggregates[1]).intValue(), 42);
    assertEquals(((Number) aggregates[2]).intValue(), 3);
  }

  private static Schema createSchema() {
    return new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(INT_COLUMN, DataType.INT)
        .addDateTime(TIME_COLUMN, DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS")
        .build();
  }

  private static GenericRow createRow(int value, long timestamp) {
    GenericRow row = new GenericRow();
    row.putValue(INT_COLUMN, value);
    row.putValue(TIME_COLUMN, timestamp);
    return row;
  }
}
