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
package org.apache.pinot.segment.local.realtime.impl.invertedindex;

import java.lang.reflect.Field;
import java.util.List;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;


public class RealtimeInvertedIndexReaderTest {

  @Test
  public void testRealtimeInvertedIndexReader() {
    RealtimeInvertedIndex realtimeInvertedIndexReader = new RealtimeInvertedIndex();

    // Add dictionary id 0, document id 0 to the inverted index (single-value dictionary id not added yet)
    // Before adding
    MutableRoaringBitmap docIds = realtimeInvertedIndexReader.getDocIds(0, 3);
    assertNotNull(docIds);
    assertTrue(docIds.isEmpty());
    // After adding
    realtimeInvertedIndexReader.add(0, 0);
    docIds = realtimeInvertedIndexReader.getDocIds(0, 3);
    assertNotNull(docIds);
    assertFalse(docIds.isEmpty());
    assertTrue(docIds.contains(0));
    assertFalse(docIds.contains(1));

    // Add dictionary id 0, document id 1 to the inverted index (single-value dictionary id already added)
    // Before adding
    docIds = realtimeInvertedIndexReader.getDocIds(1, 3);
    assertNotNull(docIds);
    assertTrue(docIds.isEmpty());
    realtimeInvertedIndexReader.add(0, 1);
    // After adding
    docIds = realtimeInvertedIndexReader.getDocIds(0, 3);
    assertNotNull(docIds);
    assertFalse(docIds.isEmpty());
    assertTrue(docIds.contains(0));
    assertTrue(docIds.contains(1));

    // Add dictionary id 1 and 2, document id 2 to the inverted index (multi-value dictionary ids not added yet)
    // Before adding dictionary id 1
    docIds = realtimeInvertedIndexReader.getDocIds(1, 3);
    assertNotNull(docIds);
    assertTrue(docIds.isEmpty());
    docIds = realtimeInvertedIndexReader.getDocIds(2, 3);
    assertNotNull(docIds);
    assertTrue(docIds.isEmpty());
    // After adding dictionary id 1 but before adding dictionary id 2
    realtimeInvertedIndexReader.add(1, 2);
    docIds = realtimeInvertedIndexReader.getDocIds(0, 3);
    assertNotNull(docIds);
    assertFalse(docIds.isEmpty());
    assertTrue(docIds.contains(0));
    assertTrue(docIds.contains(1));
    assertFalse(docIds.contains(2));
    docIds = realtimeInvertedIndexReader.getDocIds(1, 3);
    assertNotNull(docIds);
    assertFalse(docIds.isEmpty());
    assertFalse(docIds.contains(0));
    assertFalse(docIds.contains(1));
    assertTrue(docIds.contains(2));
    docIds = realtimeInvertedIndexReader.getDocIds(2, 3);
    assertNotNull(docIds);
    assertTrue(docIds.isEmpty());
    // After adding dictionary id 2
    realtimeInvertedIndexReader.add(2, 2);
    docIds = realtimeInvertedIndexReader.getDocIds(0, 3);
    assertNotNull(docIds);
    assertFalse(docIds.isEmpty());
    assertTrue(docIds.contains(0));
    assertTrue(docIds.contains(1));
    assertFalse(docIds.contains(2));
    docIds = realtimeInvertedIndexReader.getDocIds(1, 3);
    assertNotNull(docIds);
    assertFalse(docIds.isEmpty());
    assertFalse(docIds.contains(0));
    assertFalse(docIds.contains(1));
    assertTrue(docIds.contains(2));
    docIds = realtimeInvertedIndexReader.getDocIds(2, 3);
    assertFalse(docIds.isEmpty());
    assertFalse(docIds.contains(0));
    assertFalse(docIds.contains(1));
    assertTrue(docIds.contains(2));
  }

  @Test
  public void testCloseClearsBitmaps()
      throws ReflectiveOperationException {
    RealtimeInvertedIndex realtimeInvertedIndex = new RealtimeInvertedIndex();
    realtimeInvertedIndex.add(0, 0);
    realtimeInvertedIndex.add(1, 1);

    realtimeInvertedIndex.close();

    assertTrue(realtimeInvertedIndex.getDocIds(0, 2).isEmpty());
    assertTrue(realtimeInvertedIndex.getDocIds(1, 2).isEmpty());

    Field bitmapsField = RealtimeInvertedIndex.class.getDeclaredField("_bitmaps");
    bitmapsField.setAccessible(true);
    List<?> bitmaps = (List<?>) bitmapsField.get(realtimeInvertedIndex);
    assertEquals(bitmaps.size(), 0);
  }

  @Test
  public void testAddSkipsAheadToLaterDictionaryId() {
    RealtimeInvertedIndex realtimeInvertedIndex = new RealtimeInvertedIndex();
    realtimeInvertedIndex.add(2, 7);

    assertTrue(realtimeInvertedIndex.getDocIds(0, 8).isEmpty());
    assertTrue(realtimeInvertedIndex.getDocIds(1, 8).isEmpty());
    assertTrue(realtimeInvertedIndex.getDocIds(2, 8).contains(7));

    realtimeInvertedIndex.add(0, 3);
    assertTrue(realtimeInvertedIndex.getDocIds(0, 8).contains(3));
    assertTrue(realtimeInvertedIndex.getDocIds(2, 8).contains(7));
  }

  @Test
  public void testReserveNextDictIdOnEmptyIndex() {
    RealtimeInvertedIndex realtimeInvertedIndex = new RealtimeInvertedIndex();
    realtimeInvertedIndex.reserveNextDictId();

    // Reserved dictId 0 has an empty bitmap until a doc is added to it.
    MutableRoaringBitmap docIds = realtimeInvertedIndex.getDocIds(0, 2);
    assertNotNull(docIds);
    assertTrue(docIds.isEmpty());

    // Subsequent adds stay aligned: dictId 0 gets doc 0, dictId 1 is a fresh bitmap.
    realtimeInvertedIndex.add(0, 0);
    realtimeInvertedIndex.add(1, 1);
    assertTrue(realtimeInvertedIndex.getDocIds(0, 2).contains(0));
    assertTrue(realtimeInvertedIndex.getDocIds(1, 2).contains(1));
  }

  @Test
  public void testDocsPastNumDocsAreLeftOut() {
    RealtimeInvertedIndex realtimeInvertedIndex = new RealtimeInvertedIndex();
    realtimeInvertedIndex.add(0, 0);
    realtimeInvertedIndex.add(0, 2);
    realtimeInvertedIndex.add(0, 65536);
    assertEquals(realtimeInvertedIndex.getDocIds(0, 65537).toArray(), new int[]{0, 2, 65536});
    assertEquals(realtimeInvertedIndex.getDocIds(0, 3).toArray(), new int[]{0, 2});
    assertEquals(realtimeInvertedIndex.getDocIds(0, 2).toArray(), new int[]{0});
    assertTrue(realtimeInvertedIndex.getDocIds(0, 0).isEmpty());
  }

  @Test(expectedExceptions = IllegalStateException.class)
  public void testReserveNextDictIdOnNonEmptyIndexThrows() {
    RealtimeInvertedIndex realtimeInvertedIndex = new RealtimeInvertedIndex();
    realtimeInvertedIndex.add(0, 0);
    realtimeInvertedIndex.reserveNextDictId();
  }
}
