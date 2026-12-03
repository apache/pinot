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
package org.apache.pinot.core.operator.blocks;

import java.io.File;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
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
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


public class DictionaryValueBlockTest {
  private static final File INDEX_DIR = new File(FileUtils.getTempDirectory(), "DictionaryValueBlockTest");
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME = "testSegment";
  // More values than one block of 10,000, so the last block is partial
  private static final int NUM_VALUES = 25_000;
  private static final String INT_COLUMN = "intColumn";
  private static final String LONG_COLUMN = "longColumn";
  private static final String FLOAT_COLUMN = "floatColumn";
  private static final String DOUBLE_COLUMN = "doubleColumn";
  private static final String BIG_DECIMAL_COLUMN = "bigDecimalColumn";
  private static final String STRING_COLUMN = "stringColumn";
  private static final String BYTES_COLUMN = "bytesColumn";

  private ImmutableSegment _segment;

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteDirectory(INDEX_DIR);
    Schema schema = new Schema.SchemaBuilder().setSchemaName(RAW_TABLE_NAME)
        .addSingleValueDimension(INT_COLUMN, DataType.INT)
        .addSingleValueDimension(LONG_COLUMN, DataType.LONG)
        .addSingleValueDimension(FLOAT_COLUMN, DataType.FLOAT)
        .addSingleValueDimension(DOUBLE_COLUMN, DataType.DOUBLE)
        .addMetric(BIG_DECIMAL_COLUMN, DataType.BIG_DECIMAL)
        .addSingleValueDimension(STRING_COLUMN, DataType.STRING)
        .addSingleValueDimension(BYTES_COLUMN, DataType.BYTES)
        .build();
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
    List<GenericRow> rows = new ArrayList<>(NUM_VALUES);
    for (int i = 0; i < NUM_VALUES; i++) {
      GenericRow row = new GenericRow();
      row.putValue(INT_COLUMN, i * 3 - 7);
      row.putValue(LONG_COLUMN, (long) i * 1_000_000_007L);
      row.putValue(FLOAT_COLUMN, i * 0.5f);
      row.putValue(DOUBLE_COLUMN, i * 0.25);
      row.putValue(BIG_DECIMAL_COLUMN, BigDecimal.valueOf(i, 2));
      row.putValue(STRING_COLUMN, "value_" + i);
      row.putValue(BYTES_COLUMN, ("bytes_" + i).getBytes(StandardCharsets.UTF_8));
      rows.add(row);
    }
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setTableName(RAW_TABLE_NAME);
    config.setSegmentName(SEGMENT_NAME);
    config.setOutDir(INDEX_DIR.getPath());
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    driver.init(config, new GenericRowRecordReader(rows));
    driver.build();
    _segment = ImmutableSegmentLoader.load(new File(INDEX_DIR, SEGMENT_NAME), ReadMode.mmap);
  }

  @AfterClass
  public void tearDown()
      throws Exception {
    _segment.destroy();
    FileUtils.deleteDirectory(INDEX_DIR);
  }

  @DataProvider
  public Object[][] columns() {
    return new Object[][]{
        {INT_COLUMN}, {LONG_COLUMN}, {FLOAT_COLUMN}, {DOUBLE_COLUMN}, {BIG_DECIMAL_COLUMN}, {STRING_COLUMN},
        {BYTES_COLUMN}
    };
  }

  @Test(dataProvider = "columns")
  public void testValuesAndDictIds(String column) {
    Dictionary dictionary = _segment.getDataSource(column).getDictionary();
    DataType dataType = _segment.getDataSource(column).getDataSourceMetadata().getDataType();
    assertEquals(dictionary.length(), NUM_VALUES);
    for (int startDictId = 0; startDictId < NUM_VALUES; startDictId += 10_000) {
      int numDictIds = Math.min(10_000, NUM_VALUES - startDictId);
      DictionaryValueBlock block = new DictionaryValueBlock(column, dictionary, dataType, startDictId, numDictIds);
      assertEquals(block.getNumDocs(), numDictIds);
      assertNull(block.getDocIds());
      BlockValSet blockValSet = block.getBlockValueSet(column);
      assertSame(block.getBlockValueSet(ExpressionContext.forIdentifier(column)), blockValSet);
      assertEquals(blockValSet.getValueType(), dataType);
      assertTrue(blockValSet.isSingleValue());
      assertSame(blockValSet.getDictionary(), dictionary);
      assertNull(blockValSet.getNullBitmap());
      int[] dictIds = blockValSet.getDictionaryIdsSV();
      assertEquals(dictIds.length, numDictIds);
      for (int i = 0; i < numDictIds; i++) {
        assertEquals(dictIds[i], startDictId + i);
      }
      assertValues(blockValSet, dictionary, dataType.getStoredType(), startDictId, numDictIds);
    }
  }

  private static void assertValues(BlockValSet blockValSet, Dictionary dictionary, DataType storedType,
      int startDictId, int numDictIds) {
    String[] stringValues = blockValSet.getStringValuesSV();
    for (int i = 0; i < numDictIds; i++) {
      assertEquals(stringValues[i], dictionary.getStringValue(startDictId + i));
    }
    switch (storedType) {
      case INT: {
        int[] values = blockValSet.getIntValuesSV();
        long[] longValues = blockValSet.getLongValuesSV();
        double[] doubleValues = blockValSet.getDoubleValuesSV();
        for (int i = 0; i < numDictIds; i++) {
          assertEquals(values[i], dictionary.getIntValue(startDictId + i));
          assertEquals(longValues[i], dictionary.getLongValue(startDictId + i));
          assertEquals(doubleValues[i], dictionary.getDoubleValue(startDictId + i));
        }
        break;
      }
      case LONG: {
        long[] values = blockValSet.getLongValuesSV();
        for (int i = 0; i < numDictIds; i++) {
          assertEquals(values[i], dictionary.getLongValue(startDictId + i));
        }
        break;
      }
      case FLOAT: {
        float[] values = blockValSet.getFloatValuesSV();
        for (int i = 0; i < numDictIds; i++) {
          assertEquals(values[i], dictionary.getFloatValue(startDictId + i));
        }
        break;
      }
      case DOUBLE: {
        double[] values = blockValSet.getDoubleValuesSV();
        for (int i = 0; i < numDictIds; i++) {
          assertEquals(values[i], dictionary.getDoubleValue(startDictId + i));
        }
        break;
      }
      case BIG_DECIMAL: {
        BigDecimal[] values = blockValSet.getBigDecimalValuesSV();
        for (int i = 0; i < numDictIds; i++) {
          assertEquals(values[i], dictionary.getBigDecimalValue(startDictId + i));
        }
        break;
      }
      case STRING:
        break;
      case BYTES: {
        byte[][] values = blockValSet.getBytesValuesSV();
        for (int i = 0; i < numDictIds; i++) {
          assertEquals(values[i], dictionary.getBytesValue(startDictId + i));
        }
        break;
      }
      default:
        throw new IllegalStateException("Unexpected stored type: " + storedType);
    }
  }

  @Test
  public void testOtherColumnsAndRangesAreRejected() {
    Dictionary dictionary = _segment.getDataSource(INT_COLUMN).getDictionary();
    DictionaryValueBlock block = new DictionaryValueBlock(INT_COLUMN, dictionary, DataType.INT, 0, 10);
    assertThrows(IllegalArgumentException.class, () -> block.getBlockValueSet(LONG_COLUMN));
    assertThrows(IllegalArgumentException.class,
        () -> block.getBlockValueSet(ExpressionContext.forLiteral(DataType.INT, 1)));
    assertThrows(UnsupportedOperationException.class, () -> block.getBlockValueSet(new String[]{INT_COLUMN}));
    assertThrows(IllegalArgumentException.class,
        () -> new DictionaryValueBlock(INT_COLUMN, dictionary, DataType.INT, NUM_VALUES - 5, 10));
    assertThrows(IllegalArgumentException.class,
        () -> new DictionaryValueBlock(INT_COLUMN, dictionary, DataType.INT, -1, 10));
  }
}
