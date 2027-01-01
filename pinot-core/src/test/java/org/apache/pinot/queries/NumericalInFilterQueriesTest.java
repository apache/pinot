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
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;


/// Runs IN and NOT IN filters whose values do not have the column type (e.g. `intColumn IN (1.0, 2.5)`) end to end,
/// on dictionary-encoded and raw columns. Without the rewrite in `NumericalFilterOptimizer`, the server fails to
/// parse such values as column values.
public class NumericalInFilterQueriesTest extends BaseQueriesTest {
  private static final File INDEX_DIR = new File(FileUtils.getTempDirectory(), "NumericalInFilterQueriesTest");
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testSegment";
  private static final String INT_COLUMN = "intColumn";
  private static final String RAW_INT_COLUMN = "rawIntColumn";
  private static final String LONG_COLUMN = "longColumn";
  private static final String RAW_LONG_COLUMN = "rawLongColumn";
  private static final int NUM_RECORDS = 100;
  // Each query runs on 2 copies of the segment on 2 servers
  private static final int NUM_SEGMENT_COPIES = 4;

  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
      .addSingleValueDimension(INT_COLUMN, DataType.INT)
      .addSingleValueDimension(RAW_INT_COLUMN, DataType.INT)
      .addSingleValueDimension(LONG_COLUMN, DataType.LONG)
      .addSingleValueDimension(RAW_LONG_COLUMN, DataType.LONG)
      .build();
  private static final TableConfig TABLE_CONFIG = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
      .setNoDictionaryColumns(List.of(RAW_INT_COLUMN, RAW_LONG_COLUMN)).build();

  private IndexSegment _indexSegment;
  private List<IndexSegment> _indexSegments;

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
    return _indexSegments;
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(INDEX_DIR);

    // Values 0 to 99 in every column
    List<GenericRow> records = new ArrayList<>(NUM_RECORDS);
    for (int i = 0; i < NUM_RECORDS; i++) {
      GenericRow record = new GenericRow();
      record.putValue(INT_COLUMN, i);
      record.putValue(RAW_INT_COLUMN, i);
      record.putValue(LONG_COLUMN, (long) i);
      record.putValue(RAW_LONG_COLUMN, (long) i);
      records.add(record);
    }
    SegmentGeneratorConfig segmentGeneratorConfig = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA);
    segmentGeneratorConfig.setTableName(RAW_TABLE_NAME);
    segmentGeneratorConfig.setSegmentName(SEGMENT_NAME);
    segmentGeneratorConfig.setOutDir(INDEX_DIR.getPath());
    SegmentIndexCreationDriver driver =
        new SegmentIndexCreationDriver(segmentGeneratorConfig, new GenericRowRecordReader(records));
    driver.build();

    ImmutableSegment immutableSegment = ImmutableSegmentLoader.load(new File(INDEX_DIR, SEGMENT_NAME), ReadMode.mmap);
    _indexSegment = immutableSegment;
    _indexSegments = List.of(immutableSegment, immutableSegment);
  }

  @DataProvider
  public static Object[][] columns() {
    return new Object[][]{{INT_COLUMN}, {RAW_INT_COLUMN}, {LONG_COLUMN}, {RAW_LONG_COLUMN}};
  }

  @Test(dataProvider = "columns")
  public void testIn(String column) {
    // 1.0 and 3 match, 2.5 can not match any INT or LONG value
    assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " IN (1.0, 2.5, 3)"), 2);
    assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " IN (1.0, 2.0, 3.0)"), 3);
    assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " IN (1.0, 2.5)"), 1);
    assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " IN (1.5, 2.5)"), 0);
    assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " = 1.0 OR " + column + " = 2.0"), 2);
  }

  @Test(dataProvider = "columns")
  public void testNotIn(String column) {
    assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " NOT IN (1.0, 2.5, 3)"),
        NUM_RECORDS - 2);
    assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " NOT IN (1.0, 2.5)"), NUM_RECORDS - 1);
    assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " NOT IN (1.5, 2.5)"), NUM_RECORDS);
  }

  @Test
  public void testOutOfRangeValues() {
    // 3000000000 is out of the INT range, and no row of the LONG columns has it either
    for (String column : List.of(INT_COLUMN, RAW_INT_COLUMN, LONG_COLUMN, RAW_LONG_COLUMN)) {
      assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " IN (1, 3000000000)"), 1);
      assertEquals(getCount("SELECT COUNT(*) FROM testTable WHERE " + column + " NOT IN (1, 3000000000)"),
          NUM_RECORDS - 1);
    }
  }

  private long getCount(String query) {
    BrokerResponseNative brokerResponse = getBrokerResponseForOptimizedQuery(query, SCHEMA);
    assertTrue(brokerResponse.getExceptions().isEmpty(), query + ": " + brokerResponse.getExceptions());
    long count = (long) brokerResponse.getResultTable().getRows().get(0)[0];
    assertEquals(count % NUM_SEGMENT_COPIES, 0, query);
    return count / NUM_SEGMENT_COPIES;
  }

  @AfterClass
  public void tearDown() {
    _indexSegment.destroy();
    FileUtils.deleteQuietly(INDEX_DIR);
  }
}
