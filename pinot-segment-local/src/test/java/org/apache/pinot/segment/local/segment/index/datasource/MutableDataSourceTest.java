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
package org.apache.pinot.segment.local.segment.index.datasource;

import java.util.Map;
import org.apache.pinot.segment.local.realtime.impl.nullvalue.MutableNullValueVector;
import org.apache.pinot.segment.spi.index.reader.NullValueVectorReader;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


/// Tests the null value vector of [MutableDataSource], which copies the null bitmap of the consuming segment once for
/// each number of documents asked for in a row, and answers whether the column is free of nulls from the live vector.
public class MutableDataSourceTest {

  @Test
  public void testNullBitmap() {
    MutableNullValueVector mutableNullValueVector = new MutableNullValueVector();
    mutableNullValueVector.setNull(1);
    mutableNullValueVector.setNull(5);
    MutableDataSource dataSource = new MutableDataSource(new DimensionFieldSpec("col", DataType.INT, true), 6, 6, 1, 0,
        null, null, null, null, Map.of(), null, mutableNullValueVector, 0, null);
    NullValueVectorReader nullValueVector = dataSource.getNullValueVector();

    ImmutableRoaringBitmap nullBitmap = nullValueVector.getNullBitmap(6);
    assertEquals(nullBitmap.toArray(), new int[]{1, 5});
    // The consuming segment keeps indexing
    mutableNullValueVector.setNull(6);
    assertSame(nullValueVector.getNullBitmap(6), nullBitmap);
    assertEquals(nullValueVector.getNullBitmap(5).toArray(), new int[]{1});
    assertEquals(nullValueVector.getNullBitmap(7).toArray(), new int[]{1, 5, 6});
    assertEquals(nullBitmap.toArray(), new int[]{1, 5});
  }

  @Test
  public void testIsNonNull() {
    MutableNullValueVector mutableNullValueVector = new MutableNullValueVector();
    MutableDataSource dataSource = new MutableDataSource(new DimensionFieldSpec("col", DataType.INT, true), 6, 6, 1, 0,
        null, null, null, null, Map.of(), null, mutableNullValueVector, 0, null);
    NullValueVectorReader nullValueVector = dataSource.getNullValueVector();

    assertTrue(nullValueVector.isNonNull());
    mutableNullValueVector.setNull(6);
    assertFalse(nullValueVector.isNonNull());
  }
}
