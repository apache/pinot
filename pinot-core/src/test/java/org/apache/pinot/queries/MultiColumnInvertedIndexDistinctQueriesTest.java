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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.core.operator.BaseOperator;
import org.apache.pinot.core.operator.blocks.results.DistinctResultsBlock;
import org.apache.pinot.core.operator.query.MultiColumnInvertedIndexDistinctOperator;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Multi-column DISTINCT answered from inverted indexes must return the same rows as the scan-based DISTINCT.
public class MultiColumnInvertedIndexDistinctQueriesTest extends BaseQueriesTest {
  private static final File INDEX_DIR =
      new File(FileUtils.getTempDirectory(), MultiColumnInvertedIndexDistinctQueriesTest.class.getSimpleName());
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String OPT = "SET useIndexBasedDistinctOperator=true; ";
  private static final int NUM_RECORDS = 6000;

  private IndexSegment _segment;

  @Override
  protected String getFilter() {
    return "";
  }

  @Override
  protected IndexSegment getIndexSegment() {
    return _segment;
  }

  @Override
  protected List<IndexSegment> getIndexSegments() {
    return List.of(_segment);
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteQuietly(INDEX_DIR);
    Schema schema = new Schema.SchemaBuilder().addSingleValueDimension("service", DataType.STRING)
        .addSingleValueDimension("name", DataType.STRING).addSingleValueDimension("kind", DataType.INT)
        .addSingleValueDimension("rawName", DataType.STRING).build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME)
        .setInvertedIndexColumns(List.of("service", "name", "kind")).build();
    List<GenericRow> records = new ArrayList<>(NUM_RECORDS);
    for (int i = 0; i < NUM_RECORDS; i++) {
      // Each service only uses some (name, kind) pairs, so the walk must prune combinations that never co-occur
      int service = i % 5;
      int name = (i / 5) % 7;
      GenericRow record = new GenericRow();
      record.putValue("service", "service-" + service);
      record.putValue("name", "op-" + ((name + service) % 9));
      record.putValue("kind", (name * service) % 4);
      record.putValue("rawName", "op-" + name);
      records.add(record);
    }
    File segmentDir = new File(INDEX_DIR, "segment_dir");
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setTableName(RAW_TABLE_NAME);
    config.setSegmentName("segment");
    config.setOutDir(segmentDir.getAbsolutePath());
    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, new GenericRowRecordReader(records));
    driver.build();
    ImmutableSegment segment =
        ImmutableSegmentLoader.load(new File(segmentDir, "segment"), new IndexLoadingConfig(tableConfig, schema));
    _segment = segment;
  }

  @AfterClass
  public void tearDown() {
    _segment.destroy();
    FileUtils.deleteQuietly(INDEX_DIR);
  }

  @Test
  public void testMatchesScanDistinct() {
    String[] queries = {
        "SELECT DISTINCT name, kind FROM testTable WHERE service = 'service-3' LIMIT 1000",
        "SELECT DISTINCT name, kind FROM testTable LIMIT 1000",
        "SELECT DISTINCT kind, name, service FROM testTable WHERE service IN ('service-1', 'service-4') LIMIT 1000",
        "SELECT DISTINCT name, kind FROM testTable WHERE service = 'service-2' ORDER BY name DESC, kind LIMIT 3",
        "SELECT DISTINCT name, kind FROM testTable WHERE service = 'no-such-service' LIMIT 1000"
    };
    for (String query : queries) {
      BrokerResponseNative indexed = getBrokerResponse(OPT + query);
      BrokerResponseNative scanned = getBrokerResponse(query);
      assertEquals(rows(indexed), rows(scanned), query);
      if (query.contains("ORDER BY")) {
        assertEquals(indexed.getResultTable().getRows().stream().map(r -> r[0] + "/" + r[1]).toList(),
            scanned.getResultTable().getRows().stream().map(r -> r[0] + "/" + r[1]).toList(), query);
      }
    }
  }

  @Test
  public void testUsesIndexesWithoutScanning() {
    BaseOperator<DistinctResultsBlock> operator =
        getOperator(OPT + "SELECT DISTINCT name, kind FROM testTable WHERE service = 'service-3' LIMIT 1000");
    assertTrue(operator instanceof MultiColumnInvertedIndexDistinctOperator);
    operator.nextBlock();
    assertEquals(operator.toExplainString(), "DISTINCT_MULTI_COLUMN_INVERTED_INDEX(keyColumns:name, kind)");
    // Without the opt-in, or with a column that has no inverted index, the scan operator is used
    assertFalse(getOperator("SELECT DISTINCT name, kind FROM testTable LIMIT 1000")
        instanceof MultiColumnInvertedIndexDistinctOperator);
    assertFalse(getOperator(OPT + "SELECT DISTINCT name, rawName FROM testTable LIMIT 1000")
        instanceof MultiColumnInvertedIndexDistinctOperator);
  }

  @Test
  public void testLimitStopsEarly() {
    BrokerResponseNative indexed = getBrokerResponse(OPT + "SELECT DISTINCT name, kind FROM testTable LIMIT 2");
    assertEquals(indexed.getResultTable().getRows().size(), 2);
    Set<String> all = rows(getBrokerResponse("SELECT DISTINCT name, kind FROM testTable LIMIT 1000"));
    for (Object[] row : indexed.getResultTable().getRows()) {
      assertTrue(all.contains(row[0] + "/" + row[1]));
    }
  }

  private static Set<String> rows(BrokerResponseNative response) {
    assertTrue(response.getExceptions().isEmpty(), response.getExceptions().toString());
    Set<String> rows = new HashSet<>();
    for (Object[] row : response.getResultTable().getRows()) {
      StringBuilder key = new StringBuilder();
      for (Object value : row) {
        key.append(key.length() == 0 ? "" : "/").append(value);
      }
      rows.add(key.toString());
    }
    return rows;
  }
}
