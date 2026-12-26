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
package org.apache.pinot.segment.local.segment.creator.impl;

import java.io.File;
import java.util.Set;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentColumnReaderFactory;
import org.apache.pinot.segment.spi.ImmutableSegment;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.utils.ReadMode;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;


/// Tests for [PinotSegmentColumnReaderFactory] and the [ColumnReader]s it hands out.
public class ColumnReaderInterfaceTest extends ColumnarSegmentBuildingTestBase {

  @Test
  public void testColumnReaderFactory()
      throws Exception {
    // Create a segment to test column reader factory with
    File segmentDir = createRowMajorSegment();
    ImmutableSegment segment = ImmutableSegmentLoader.load(segmentDir, ReadMode.mmap);

    try {
      Set<String> columns = _originalSchema.getPhysicalColumnNames();
      try (PinotSegmentColumnReaderFactory factory = new PinotSegmentColumnReaderFactory(segment, columns, false)) {
        assertEquals(factory.getTotalDocs(), _testData.size());
        for (String column : columns) {
          assertNotNull(factory.getColumnReader(column));
        }

        // Test getting individual column readers
        ColumnReader stringReader = factory.getColumnReader(STRING_COL_1);
        assertEquals(stringReader.getColumnName(), STRING_COL_1);

        ColumnReader mvReader = factory.getColumnReader(MV_INT_COL);
        assertEquals(mvReader.getColumnName(), MV_INT_COL);

        // Test reading values by document ID
        assertEquals(stringReader.getValue(0), "string1_0");
        assertEquals(stringReader.getValue(1), "string1_1");
      }
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testColumnReaderFactoryWithNewColumns()
      throws Exception {
    // Create a segment to test with
    File segmentDir = createRowMajorSegment();
    ImmutableSegment segment = ImmutableSegmentLoader.load(segmentDir, ReadMode.mmap);

    try {
      // A requested column that the segment does not have gets no reader
      try (PinotSegmentColumnReaderFactory factory = new PinotSegmentColumnReaderFactory(segment,
          _extendedSchema.getPhysicalColumnNames(), false)) {
        assertNull(factory.getColumnReader(NEW_STRING_COL));
        assertNotNull(factory.getColumnReader(STRING_COL_1));
        assertEquals(factory.getTotalDocs(), _testData.size());
      }
    } finally {
      segment.destroy();
    }
  }
}
