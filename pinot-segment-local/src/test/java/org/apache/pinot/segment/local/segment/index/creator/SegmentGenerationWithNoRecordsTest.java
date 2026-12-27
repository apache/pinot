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
package org.apache.pinot.segment.local.segment.index.creator;

import com.google.common.collect.Lists;
import java.io.File;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.PinotBuffersAfterMethodCheckRule;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentColumnReaderFactory;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.ColumnReaderFactory;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;


/// Tests segment generation for empty files
public class SegmentGenerationWithNoRecordsTest implements PinotBuffersAfterMethodCheckRule {
  private static final String STRING_COLUMN1 = "string_col1";
  private static final String STRING_COLUMN2 = "string_col2";
  private static final String STRING_COLUMN3 = "string_col3";
  private static final String STRING_COLUMN4 = "string_col4";
  private static final String LONG_COLUMN1 = "long_col1";
  private static final String LONG_COLUMN2 = "long_col2";
  private static final String LONG_COLUMN3 = "long_col3";
  private static final String LONG_COLUMN4 = "long_col4";
  private static final String MV_INT_COLUMN = "mv_col";
  private static final String DATE_TIME_COLUMN = "date_time_col";
  private static final String SEGMENT_DIR_NAME =
      FileUtils.getTempDirectoryPath() + File.separator + "segmentNoRecordsTest";
  private static final String SEGMENT_NAME = "testSegment";

  private Schema _schema;
  private TableConfig _tableConfig;

  @BeforeClass
  public void setup() {
    _tableConfig =
        new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").setTimeColumnName(DATE_TIME_COLUMN)
            .setInvertedIndexColumns(Lists.newArrayList(STRING_COLUMN1)).setSortedColumn(LONG_COLUMN1)
            .setRangeIndexColumns(Lists.newArrayList(STRING_COLUMN2))
            .setNoDictionaryColumns(Lists.newArrayList(LONG_COLUMN2))
            .setVarLengthDictionaryColumns(Lists.newArrayList(STRING_COLUMN3))
            .setOnHeapDictionaryColumns(Lists.newArrayList(LONG_COLUMN3)).build();
    _tableConfig.getIndexingConfig().setEnableDefaultStarTree(true);
    _schema = new Schema.SchemaBuilder().addSingleValueDimension(STRING_COLUMN1, FieldSpec.DataType.STRING)
        .addSingleValueDimension(STRING_COLUMN2, FieldSpec.DataType.STRING)
        .addSingleValueDimension(STRING_COLUMN3, FieldSpec.DataType.STRING)
        .addSingleValueDimension(STRING_COLUMN4, FieldSpec.DataType.STRING)
        .addSingleValueDimension(LONG_COLUMN1, FieldSpec.DataType.LONG)
        .addSingleValueDimension(LONG_COLUMN2, FieldSpec.DataType.LONG)
        .addSingleValueDimension(LONG_COLUMN3, FieldSpec.DataType.LONG)
        .addMultiValueDimension(MV_INT_COLUMN, FieldSpec.DataType.INT).addMetric(LONG_COLUMN4, FieldSpec.DataType.LONG)
        .addDateTime(DATE_TIME_COLUMN, FieldSpec.DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS").build();
  }

  @BeforeMethod
  public void reset() {
    FileUtils.deleteQuietly(new File(SEGMENT_DIR_NAME));
  }

  @DataProvider(name = "columnar")
  public Object[][] columnar() {
    return new Object[][]{{false}, {true}};
  }

  @Test(dataProvider = "columnar")
  public void testNumDocs(boolean columnar)
      throws Exception {
    File segmentDir = buildSegment(columnar);
    SegmentMetadataImpl metadata = new SegmentMetadataImpl(segmentDir);
    Assert.assertEquals(metadata.getTotalDocs(), 0);
    Assert.assertEquals(metadata.getTimeColumn(), DATE_TIME_COLUMN);
    Assert.assertEquals(metadata.getTimeUnit(), TimeUnit.MILLISECONDS);
    Assert.assertEquals(metadata.getStartTime(), metadata.getEndTime());
    Assert.assertTrue(metadata.getAllColumns().containsAll(_schema.getColumnNames()));
    try (PinotSegmentRecordReader segmentRecordReader = new PinotSegmentRecordReader(segmentDir)) {
      Assert.assertFalse(segmentRecordReader.hasNext());
    }
  }

  /// A segment without records stores no index for its columns, and is rebuilt into another segment without records.
  @Test
  public void testRebuildFromEmptySegment()
      throws Exception {
    ImmutableSegment segment = ImmutableSegmentLoader.load(buildSegment(false), ReadMode.mmap);
    try (ColumnReaderFactory columnReaderFactory =
        new PinotSegmentColumnReaderFactory(segment, _schema.getPhysicalColumnNames(), true)) {
      SegmentGeneratorConfig config = createSegmentGeneratorConfig(_tableConfig);
      config.setSegmentName("rebuiltSegment");
      SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(config, columnReaderFactory);
      driver.build();
      SegmentMetadataImpl metadata = new SegmentMetadataImpl(driver.getOutputDirectory());
      Assert.assertEquals(metadata.getTotalDocs(), 0);
      Assert.assertTrue(metadata.getAllColumns().containsAll(_schema.getColumnNames()));
    } finally {
      segment.destroy();
    }
  }

  /// An input without records fails the build when `failOnEmptySegment` is set, also for a table without a time column.
  @Test(dataProvider = "columnar", expectedExceptions = IllegalStateException.class,
      expectedExceptionsMessageRegExp = "No record in data source")
  public void testFailOnEmptySegment(boolean columnar)
      throws Exception {
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName("testTable").build();
    SegmentGeneratorConfig config = createSegmentGeneratorConfig(tableConfig);
    config.setFailOnEmptySegment(true);
    createDriver(config, columnar).build();
  }

  /// Builds a segment from a source without records, column by column from a [ColumnReaderFactory] when `columnar` is
  /// set and row by row from a record reader otherwise. Returns the segment directory.
  private File buildSegment(boolean columnar)
      throws Exception {
    SegmentIndexCreationDriver driver = createDriver(createSegmentGeneratorConfig(_tableConfig), columnar);
    driver.build();
    driver.getOutputDirectory().deleteOnExit();
    return driver.getOutputDirectory();
  }

  private SegmentGeneratorConfig createSegmentGeneratorConfig(TableConfig tableConfig) {
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, _schema);
    config.setOutDir(SEGMENT_DIR_NAME);
    config.setSegmentName(SEGMENT_NAME);
    return config;
  }

  private static SegmentIndexCreationDriver createDriver(SegmentGeneratorConfig config, boolean columnar)
      throws Exception {
    return columnar
        ? new SegmentIndexCreationDriver(config, mock(ColumnReaderFactory.class))
        : new SegmentIndexCreationDriver(config, new GenericRowRecordReader(List.of()));
  }
}
