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
package org.apache.pinot.core.operator.filter;

import javax.annotation.Nullable;
import org.apache.pinot.core.operator.dociditerators.BitmapBasedDocIdIterator;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.local.realtime.impl.invertedindex.RealtimeInvertedIndex;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.reader.InvertedIndexReader;
import org.apache.pinot.segment.spi.index.reader.NullValueVectorReader;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.Test;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


/// Tests for realtime bitmap snapshots, matching-document counts, and null handling in
/// [InvertedIndexFilterOperator].
public class InvertedIndexFilterOperatorTest {
  private static final int NUM_DOCS = 1000;

  @Test
  public void testRealtimeFilterTrimsOwnedSnapshotInPlace() {
    MutableRoaringBitmap[] snapshot = new MutableRoaringBitmap[1];
    try (RealtimeInvertedIndex reader = new RealtimeInvertedIndex() {
      @Override
      public MutableRoaringBitmap getDocIds(int dictId) {
        MutableRoaringBitmap docIds = super.getDocIds(dictId);
        snapshot[0] = docIds;
        return docIds;
      }
    }) {
      reader.add(0, 1);
      reader.add(0, NUM_DOCS);
      InvertedIndexFilterOperator operator = newOperator(true, false, new int[]{0}, reader, null);
      BitmapBasedDocIdIterator iterator = (BitmapBasedDocIdIterator) operator.getNextBlockWithoutNullHandling()
          .iterator();
      assertSame(iterator.getDocIds(), snapshot[0]);
      assertEquals(iterator.getDocIds().toArray(), new int[]{1});
      assertEquals(reader.getDocIds(0).toArray(), new int[]{1, NUM_DOCS});
    }
  }

  // SV path: union cardinality equals sum of per-bitmap cardinalities under the disjoint invariant
  @Test
  public void testSvSumCardinalities() {
    ImmutableRoaringBitmap b0 = bitmap(0, 1, 2, 3);
    ImmutableRoaringBitmap b1 = bitmap(4, 5, 6);
    ImmutableRoaringBitmap b2 = bitmap(7, 8, 9, 10, 11);
    InvertedIndexFilterOperator operator =
        newOperator(true, false, new int[]{0, 1, 2}, new ImmutableRoaringBitmap[]{b0, b1, b2});
    assertEquals(operator.getNumMatchingDocs(), 12);
  }

  // SV exclusive path: numDocs minus sum of non-matching cardinalities; also exercises getNonMatchingDictIds
  @Test
  public void testSvExclusive() {
    ImmutableRoaringBitmap b0 = bitmap(0, 1, 2, 3);
    ImmutableRoaringBitmap b1 = bitmap(4, 5, 6);
    InvertedIndexFilterOperator operator =
        newOperator(true, true, new int[]{0, 1}, new ImmutableRoaringBitmap[]{b0, b1});
    assertEquals(operator.getNumMatchingDocs(), NUM_DOCS - 7);
  }

  // MV {@code case 2} arm: pairwise {@code ImmutableRoaringBitmap.orCardinality} with overlap
  @Test
  public void testMvCase2Pairwise() {
    ImmutableRoaringBitmap b0 = bitmap(0, 1, 2, 3, 4);
    ImmutableRoaringBitmap b1 = bitmap(3, 4, 5, 6);
    InvertedIndexFilterOperator operator =
        newOperator(false, false, new int[]{0, 1}, new ImmutableRoaringBitmap[]{b0, b1});
    // Union {0,1,2,3,4,5,6} -> 7. Sum-of-cardinalities would give 9 (wrong for MV).
    assertEquals(operator.getNumMatchingDocs(), 7);
  }

  // MV default arm: regression guard — must return UNION cardinality, never sum
  @Test
  public void testMvUnionWithOverlap() {
    ImmutableRoaringBitmap b0 = bitmap(0, 1, 2, 3, 4);
    ImmutableRoaringBitmap b1 = bitmap(3, 4, 5, 6);
    ImmutableRoaringBitmap b2 = bitmap(5, 6, 7);
    InvertedIndexFilterOperator operator =
        newOperator(false, false, new int[]{0, 1, 2}, new ImmutableRoaringBitmap[]{b0, b1, b2});
    // Union {0..7} -> 8. Sum-of-cardinalities would give 12.
    assertEquals(operator.getNumMatchingDocs(), 8);
  }

  // Empty dictIds + exclusive: an easy-to-miss edge — must return numDocs, not 0. Also exercises MV case 0
  @Test
  public void testMvEmptyDictIdsExclusive() {
    InvertedIndexFilterOperator operator =
        newOperator(false, true, new int[0], new ImmutableRoaringBitmap[0]);
    assertEquals(operator.getNumMatchingDocs(), NUM_DOCS);
  }

  // Null handling: null rows are UNKNOWN, so they are left out of the count and the bitmaps on both sides of exclusive
  @Test
  public void testNullRowsAreExcluded() {
    ImmutableRoaringBitmap b0 = bitmap(0, 1, 2, 3);
    ImmutableRoaringBitmap b1 = bitmap(4, 5, 6);
    ImmutableRoaringBitmap nullBitmap = bitmap(3, 100);
    InvertedIndexFilterOperator operator =
        newOperator(true, false, new int[]{0, 1}, new ImmutableRoaringBitmap[]{b0, b1}, nullBitmap);
    assertTrue(operator.mayHaveNulls());
    assertEquals(operator.getNumMatchingDocs(), 6);
    assertEquals(operator.getBitmaps().reduce().toArray(), new int[]{0, 1, 2, 4, 5, 6});

    operator = newOperator(true, true, new int[]{0, 1}, new ImmutableRoaringBitmap[]{b0, b1}, nullBitmap);
    assertEquals(operator.getNumMatchingDocs(), NUM_DOCS - 8);
    assertFalse(operator.getBitmaps().reduce().contains(100));
  }

  // Multi-value postings overlap, so the null rows among the matches are counted on the union
  @Test
  public void testNullRowsAreExcludedOnMultiValueColumn() {
    ImmutableRoaringBitmap b0 = bitmap(0, 1, 2, 3, 4);
    ImmutableRoaringBitmap b1 = bitmap(3, 4, 5, 6);
    ImmutableRoaringBitmap nullBitmap = bitmap(3, 100);
    InvertedIndexFilterOperator operator =
        newOperator(false, false, new int[]{0, 1}, new ImmutableRoaringBitmap[]{b0, b1}, nullBitmap);
    assertEquals(operator.getNumMatchingDocs(), 6);

    operator = newOperator(false, true, new int[]{0, 1}, new ImmutableRoaringBitmap[]{b0, b1}, nullBitmap);
    assertEquals(operator.getNumMatchingDocs(), NUM_DOCS - 8);
  }

  // An empty null vector leaves the two-valued shortcuts in place
  @Test
  public void testEmptyNullBitmapIsIgnored() {
    ImmutableRoaringBitmap b0 = bitmap(0, 1, 2, 3);
    InvertedIndexFilterOperator operator =
        newOperator(true, false, new int[]{0}, new ImmutableRoaringBitmap[]{b0}, bitmap());
    assertFalse(operator.mayHaveNulls());
    assertEquals(operator.getNumMatchingDocs(), 4);
  }

  // ----- helpers -----

  private static ImmutableRoaringBitmap bitmap(int... docIds) {
    MutableRoaringBitmap bitmap = new MutableRoaringBitmap();
    for (int docId : docIds) {
      bitmap.add(docId);
    }
    return bitmap;
  }

  private static InvertedIndexFilterOperator newOperator(boolean singleValue, boolean exclusive, int[] dictIds,
      ImmutableRoaringBitmap[] perDictIdBitmaps) {
    return newOperator(singleValue, exclusive, dictIds, perDictIdBitmaps, null);
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static InvertedIndexFilterOperator newOperator(boolean singleValue, boolean exclusive, int[] dictIds,
      ImmutableRoaringBitmap[] perDictIdBitmaps, @Nullable ImmutableRoaringBitmap nullBitmap) {
    InvertedIndexReader reader = mock(InvertedIndexReader.class);
    for (int i = 0; i < dictIds.length; i++) {
      when(reader.getDocIds(dictIds[i])).thenReturn(perDictIdBitmaps[i]);
    }
    return newOperator(singleValue, exclusive, dictIds, reader, nullBitmap);
  }

  private static InvertedIndexFilterOperator newOperator(boolean singleValue, boolean exclusive, int[] dictIds,
      InvertedIndexReader<?> reader, @Nullable ImmutableRoaringBitmap nullBitmap) {
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.isNullHandlingEnabled()).thenReturn(nullBitmap != null);

    DataSourceMetadata metadata = mock(DataSourceMetadata.class);
    when(metadata.isSingleValue()).thenReturn(singleValue);

    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getDataSourceMetadata()).thenReturn(metadata);
    doReturn(reader).when(dataSource).getInvertedIndex();
    if (nullBitmap != null) {
      NullValueVectorReader nullValueVector = mock(NullValueVectorReader.class);
      when(nullValueVector.getNullBitmap()).thenReturn(nullBitmap);
      when(dataSource.getNullValueVector()).thenReturn(nullValueVector);
    }

    PredicateEvaluator predicateEvaluator = mock(PredicateEvaluator.class);
    when(predicateEvaluator.isExclusive()).thenReturn(exclusive);
    if (exclusive) {
      when(predicateEvaluator.getNonMatchingDictIds()).thenReturn(dictIds);
    } else {
      when(predicateEvaluator.getMatchingDictIds()).thenReturn(dictIds);
    }

    return new InvertedIndexFilterOperator(queryContext, predicateEvaluator, dataSource, NUM_DOCS);
  }
}
