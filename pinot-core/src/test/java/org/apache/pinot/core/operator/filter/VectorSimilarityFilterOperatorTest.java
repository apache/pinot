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

import it.unimi.dsi.fastutil.ints.Int2FloatMap;
import it.unimi.dsi.fastutil.ints.Int2FloatOpenHashMap;
import java.util.Map;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.predicate.VectorSimilarityPredicate;
import org.apache.pinot.segment.spi.index.creator.VectorIndexConfig;
import org.apache.pinot.segment.spi.index.reader.EfSearchAware;
import org.apache.pinot.segment.spi.index.reader.FilterAwareVectorIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReaderContext;
import org.apache.pinot.segment.spi.index.reader.NprobeAware;
import org.apache.pinot.segment.spi.index.reader.VectorIndexReader;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.mockito.Mockito;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


/// Tests for [VectorSimilarityFilterOperator] with multi-backend support.
public class VectorSimilarityFilterOperatorTest {

  @Test
  public void testBackwardCompatibleSearch() {
    // Original 3-arg constructor, no query options
    MutableRoaringBitmap expectedResult = new MutableRoaringBitmap();
    expectedResult.add(1);
    expectedResult.add(3);
    expectedResult.add(5);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 2.0f, 3.0f};
    when(mockReader.getDocIds(queryVector, 3, 100)).thenReturn(expectedResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 3);

    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate, 100);

    Assert.assertEquals(operator.getNumMatchingDocs(), 3);
    ImmutableRoaringBitmap result = operator.getBitmaps().reduce();
    Assert.assertTrue(result.contains(1));
    Assert.assertTrue(result.contains(3));
    Assert.assertTrue(result.contains(5));
  }

  @Test
  public void testNprobeDispatchToIvfReader() {
    // Create a mock reader that implements both VectorIndexReader and NprobeAware
    NprobeAwareVectorReader mockReader = mock(NprobeAwareVectorReader.class);
    float[] queryVector = {1.0f, 2.0f};
    MutableRoaringBitmap expectedResult = new MutableRoaringBitmap();
    expectedResult.add(0);
    expectedResult.add(2);
    when(mockReader.getDocIds(queryVector, 2, 100)).thenReturn(expectedResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 2);

    VectorSearchParams params = new VectorSearchParams(16, false, null, null, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, null);

    ImmutableRoaringBitmap result = operator.getBitmaps().reduce();
    Assert.assertEquals(result.getCardinality(), 2);
    // Verify nprobe was set before search
    verify(mockReader).setNprobe(16);
    verify(mockReader).clearNprobe();
  }

  @Test
  public void testNprobeNotCalledOnHnswReader() {
    // Plain VectorIndexReader (HNSW-like) should not get setNprobe called
    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 2.0f};
    MutableRoaringBitmap expectedResult = new MutableRoaringBitmap();
    expectedResult.add(0);
    when(mockReader.getDocIds(queryVector, 1, 100)).thenReturn(expectedResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 1);

    VectorSearchParams params = new VectorSearchParams(16, false, null, null, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, null);

    ImmutableRoaringBitmap result = operator.getBitmaps().reduce();
    Assert.assertEquals(result.getCardinality(), 1);
    // Reader is NOT NprobeAware, so no setNprobe should be called
  }

  @Test
  public void testExactRerankRefinesResults() {
    // ANN returns 4 candidates, rerank should refine to top-2
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0); // near
    annResult.add(1); // far
    annResult.add(2); // farthest
    annResult.add(3); // very near

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    // When rerank is enabled, searchCount = maxCandidates(20) since topK*10 > topK
    when(mockReader.getDocIds(Mockito.eq(queryVector), Mockito.anyInt(), Mockito.anyInt())).thenReturn(annResult);

    // Forward index provides actual vectors for reranking
    float[][] vectors = {
        {0.9f, 0.1f},  // doc 0 - distance = 0.02
        {0.0f, 1.0f},  // doc 1 - distance = 2.0
        {-1.0f, 0.0f}, // doc 2 - distance = 4.0
        {1.0f, 0.0f},  // doc 3 - distance = 0.0
    };

    ForwardIndexReader<?> mockForward = createMockForwardIndexReader(vectors);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 2);

    VectorSearchParams params = new VectorSearchParams(null, true, null, null, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        10, params, mockForward);

    ImmutableRoaringBitmap result = operator.getBitmaps().reduce();
    Assert.assertEquals(result.getCardinality(), 2);
    // Should contain doc 3 (distance=0.0) and doc 0 (distance=0.02), NOT doc 1 or doc 2
    Assert.assertTrue(result.contains(3), "doc 3 (distance=0.0) should be in results");
    Assert.assertTrue(result.contains(0), "doc 0 (distance=0.02) should be in results");
    Assert.assertFalse(result.contains(1), "doc 1 (distance=2.0) should not be in top-2");
    Assert.assertFalse(result.contains(2), "doc 2 (distance=4.0) should not be in top-2");
  }

  @Test
  public void testRerankWithMaxCandidates() {
    // Verify that maxCandidates affects the number of ANN candidates requested
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    // maxCandidates=50, topK=5, numDocs=40 -> should clamp to 40
    when(mockReader.getDocIds(queryVector, 40, 40)).thenReturn(annResult);

    ForwardIndexReader<?> mockForward = createMockForwardIndexReader(new float[][]{{1.0f, 0.0f}});

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 5);

    VectorSearchParams params = new VectorSearchParams(null, true, 50, null, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        40, params, mockForward);

    operator.getBitmaps();
    verify(mockReader).getDocIds(queryVector, 40, 40);
  }

  @Test
  public void testRerankDisabledSearchesForTopK() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);
    annResult.add(1);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    // Without rerank, should search for exactly topK
    when(mockReader.getDocIds(queryVector, 2, 100)).thenReturn(annResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 2);

    VectorSearchParams params = new VectorSearchParams(null, false, null, null, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, null);

    operator.getBitmaps();
    verify(mockReader).getDocIds(queryVector, 2, 100);
  }

  @Test
  public void testRerankWithoutForwardIndexSkipsRerank() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);
    annResult.add(3);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(queryVector, 2, 100)).thenReturn(annResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 2);

    VectorSearchParams params = new VectorSearchParams(null, true, null, null, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, null);

    ImmutableRoaringBitmap result = operator.getBitmaps().reduce();
    Assert.assertEquals(result.getCardinality(), 2);
    Assert.assertTrue(result.contains(0));
    Assert.assertTrue(result.contains(3));
    verify(mockReader).getDocIds(queryVector, 2, 100);
  }

  @Test
  public void testCanProduceBitmaps() {
    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, new float[]{1.0f}, 1);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate, 1);
    Assert.assertTrue(operator.canProduceBitmaps());
  }

  @Test
  public void testExplainString() {
    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, new float[]{1.0f, 2.0f}, 5);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, VectorSearchParams.DEFAULT, null,
        createVectorIndexConfig("IVF_PQ", VectorIndexConfig.VectorDistanceFunction.COSINE));
    String explain = operator.toExplainString();
    Assert.assertTrue(explain.contains("VECTOR_SIMILARITY_INDEX"));
    Assert.assertTrue(explain.contains("embedding"));
    Assert.assertTrue(explain.contains("5"));
    Assert.assertTrue(explain.contains("backend:IVF_PQ"));
    Assert.assertTrue(explain.contains("distanceFunction:COSINE"));
    Assert.assertTrue(explain.contains("effectiveExactRerank:false"));
    Assert.assertTrue(explain.contains("effectiveCandidateCount:5"));
  }

  @Test
  public void testExplainUsesClampedEffectiveNprobe() {
    NprobeAwareVectorReader mockReader = mock(NprobeAwareVectorReader.class);
    when(mockReader.getIndexDebugInfo()).thenReturn(Map.of("backend", "IVF_FLAT", "nlist", 4, "effectiveNprobe", 4));

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, new float[]{1.0f, 2.0f}, 5);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, new VectorSearchParams(16, false, null, null, null, null, null), null,
        createVectorIndexConfig("IVF_FLAT", VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN));

    String explain = operator.toExplainString();
    Assert.assertTrue(explain.contains("effectiveNprobe:4"));
  }

  @Test
  public void testNprobeAndRerankCombined() {
    // Test that both nprobe and rerank work together
    NprobeAwareVectorReader mockReader = mock(NprobeAwareVectorReader.class);
    float[] queryVector = {1.0f, 0.0f};
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);
    annResult.add(1);
    when(mockReader.getDocIds(Mockito.eq(queryVector), Mockito.anyInt(), Mockito.anyInt())).thenReturn(annResult);

    float[][] vectors = {
        {1.0f, 0.0f},  // doc 0 - distance = 0.0
        {0.0f, 1.0f},  // doc 1 - distance = 2.0
    };
    ForwardIndexReader<?> mockForward = createMockForwardIndexReader(vectors);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 1);

    VectorSearchParams params = new VectorSearchParams(8, true, 20, null, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, mockForward);

    ImmutableRoaringBitmap result = operator.getBitmaps().reduce();
    // After rerank with topK=1, only the closest doc should remain
    Assert.assertEquals(result.getCardinality(), 1);
    Assert.assertTrue(result.contains(0));
    // Verify nprobe was set
    verify(mockReader).setNprobe(8);
    verify(mockReader).clearNprobe();
  }

  @Test
  public void testNprobeClearedWhenSearchThrows() {
    NprobeAwareVectorReader mockReader = mock(NprobeAwareVectorReader.class);
    float[] queryVector = {1.0f, 2.0f};
    when(mockReader.getDocIds(queryVector, 2, 100)).thenThrow(new RuntimeException("boom"));

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 2);

    VectorSearchParams params = new VectorSearchParams(16, false, null, null, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, null);

    try {
      operator.getBitmaps();
      Assert.fail("Expected vector search failure");
    } catch (RuntimeException e) {
      Assert.assertEquals(e.getMessage(), "boom");
    }

    verify(mockReader).setNprobe(16);
    verify(mockReader).clearNprobe();
  }

  @Test
  public void testIvfPqDefaultRerankUsesExpandedCandidateCount() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);
    annResult.add(1);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(queryVector, 10, 10)).thenReturn(annResult);

    ForwardIndexReader<?> mockForward = createMockForwardIndexReader(new float[][]{
        {1.0f, 0.0f},
        {0.0f, 1.0f}
    });

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 2);

    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate, 10,
        VectorSearchParams.DEFAULT, mockForward,
        createVectorIndexConfig("IVF_PQ", VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN));

    operator.getBitmaps();
    verify(mockReader).getDocIds(queryVector, 10, 10);
  }

  @Test
  public void testExplicitRerankDisableOverridesIvfPqDefault() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(queryVector, 2, 10)).thenReturn(annResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 2);

    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate, 10,
        new VectorSearchParams(null, false, null, null, null, null, null),
        createMockForwardIndexReader(new float[][]{{1.0f, 0.0f}}),
        createVectorIndexConfig("IVF_PQ", VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN));

    operator.getBitmaps();
    verify(mockReader).getDocIds(queryVector, 2, 10);
  }

  @Test
  public void testCosineRerankUsesConfiguredDistance() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);
    annResult.add(1);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(Mockito.eq(queryVector), Mockito.anyInt(), Mockito.anyInt())).thenReturn(annResult);

    float[][] vectors = {
        {10.0f, 0.0f},  // farther in L2, identical in cosine
        {0.9f, 0.1f},   // closer in L2, slightly worse cosine
    };

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 1);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate, 10,
        new VectorSearchParams(null, true, null, null, null, null, null), createMockForwardIndexReader(vectors),
        createVectorIndexConfig("IVF_PQ", VectorIndexConfig.VectorDistanceFunction.COSINE));

    ImmutableRoaringBitmap result = operator.getBitmaps().reduce();
    Assert.assertEquals(result.getCardinality(), 1);
    Assert.assertTrue(result.contains(0), "Configured cosine rerank should keep the cosine-identical vector");
  }

  @Test
  public void testFilteredAnnReportsCorrectExecutionMode() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);
    annResult.add(1);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(Mockito.eq(queryVector), Mockito.anyInt(), Mockito.anyInt())).thenReturn(annResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 2);

    // Without metadata filter: ANN_TOP_K
    VectorSimilarityFilterOperator noFilter = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, VectorSearchParams.DEFAULT, null, null, false);
    String explainNoFilter = noFilter.toExplainString();
    Assert.assertTrue(explainNoFilter.contains("executionMode:ANN_TOP_K"),
        "Expected ANN_TOP_K but got: " + explainNoFilter);

    // With metadata filter: ANN_THEN_FILTER
    VectorSimilarityFilterOperator withFilter = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, VectorSearchParams.DEFAULT, null, null, true);
    String explainWithFilter = withFilter.toExplainString();
    Assert.assertTrue(explainWithFilter.contains("executionMode:ANN_THEN_FILTER"),
        "Expected ANN_THEN_FILTER but got: " + explainWithFilter);
  }

  @Test
  public void testFilteredAnnWithRerankReportsCorrectMode() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(Mockito.eq(queryVector), Mockito.anyInt(), Mockito.anyInt())).thenReturn(annResult);

    ForwardIndexReader<?> mockForward = createMockForwardIndexReader(new float[][]{{1.0f, 0.0f}});

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 1);

    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, new VectorSearchParams(null, true, null, null, null, null, null), mockForward, null, true);
    String explain = operator.toExplainString();
    Assert.assertTrue(explain.contains("executionMode:ANN_THEN_FILTER_THEN_RERANK"),
        "Expected ANN_THEN_FILTER_THEN_RERANK but got: " + explain);
  }

  @Test
  public void testThresholdSearchReturnsOnlyWithinDistance() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);
    annResult.add(1);
    annResult.add(2);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(Mockito.eq(queryVector), Mockito.anyInt(), Mockito.anyInt())).thenReturn(annResult);

    // Doc 0: exact distance 0.0 (same vector) -> within threshold 0.5
    // Doc 1: exact distance 2.0 (L2 squared to [0,1]) -> outside threshold 0.5
    // Doc 2: exact distance 0.01 (L2 squared to [0.9,0.1]) -> within threshold 0.5
    float[][] vectors = {
        {1.0f, 0.0f},
        {0.0f, 1.0f},
        {0.9f, 0.1f},
    };
    ForwardIndexReader<?> mockForward = createMockForwardIndexReader(vectors);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 10);

    VectorSearchParams params = new VectorSearchParams(null, null, null, 0.5f, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, mockForward,
        createVectorIndexConfig("HNSW", VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN), false);

    ImmutableRoaringBitmap result = operator.getBitmaps().reduce();
    Assert.assertTrue(result.contains(0), "Doc 0 should be within threshold");
    Assert.assertFalse(result.contains(1), "Doc 1 should be outside threshold");
    Assert.assertTrue(result.contains(2), "Doc 2 should be within threshold");
  }

  @Test
  public void testThresholdSearchReportsCorrectExecutionMode() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(Mockito.eq(queryVector), Mockito.anyInt(), Mockito.anyInt())).thenReturn(annResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 10);

    VectorSearchParams params = new VectorSearchParams(null, null, null, 0.5f, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, null, null, false);

    String explain = operator.toExplainString();
    Assert.assertTrue(explain.contains("executionMode:ANN_THRESHOLD_SCAN"),
        "Expected ANN_THRESHOLD_SCAN but got: " + explain);
  }

  @Test
  public void testThresholdWithFilterReportsCorrectMode() {
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(Mockito.eq(queryVector), Mockito.anyInt(), Mockito.anyInt())).thenReturn(annResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 10);

    VectorSearchParams params = new VectorSearchParams(null, null, null, 0.5f, null, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, null, null, true);

    String explain = operator.toExplainString();
    Assert.assertTrue(explain.contains("executionMode:ANN_THRESHOLD_THEN_FILTER"),
        "Expected ANN_THRESHOLD_THEN_FILTER but got: " + explain);
  }

  @Test
  public void testFilteredAnnDoesNotOverfetch() {
    // Filtered ANN should NOT over-fetch: vectorSimilarity(col, q, 5) must return at most 5 docs.
    // The metadata filter (bitmap AND) reduces this set further.
    MutableRoaringBitmap annResult = new MutableRoaringBitmap();
    annResult.add(0);

    VectorIndexReader mockReader = mock(VectorIndexReader.class);
    float[] queryVector = {1.0f, 0.0f};
    when(mockReader.getDocIds(queryVector, 5, 100)).thenReturn(annResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 5);

    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, VectorSearchParams.DEFAULT, null, null, true);
    operator.getBitmaps();
    // Verify topK is used as-is (no over-fetch)
    verify(mockReader).getDocIds(queryVector, 5, 100);
  }

  @Test
  public void testHnswRuntimeControlsAreDispatchedAndCleared() {
    EfSearchAwareVectorReader mockReader = mock(EfSearchAwareVectorReader.class);
    float[] queryVector = {1.0f, 2.0f};
    MutableRoaringBitmap expectedResult = new MutableRoaringBitmap();
    expectedResult.add(0);
    when(mockReader.getDocIds(queryVector, 1, 100)).thenReturn(expectedResult);

    ExpressionContext lhs = ExpressionContext.forIdentifier("embedding");
    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(lhs, queryVector, 1);
    VectorSearchParams params = new VectorSearchParams(null, false, null, null, 32, false, false);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, null,
        createVectorIndexConfig("HNSW", VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN));

    ImmutableRoaringBitmap result = operator.getBitmaps().reduce();
    Assert.assertEquals(result.getCardinality(), 1);
    verify(mockReader).setEfSearch(32);
    verify(mockReader).setUseRelativeDistance(false);
    verify(mockReader).setUseBoundedQueue(false);
    verify(mockReader).clearEfSearch();
    verify(mockReader).clearUseRelativeDistance();
    verify(mockReader).clearUseBoundedQueue();
    verify(mockReader, never()).getIndexDebugInfo();

    String explain = operator.toExplainString();
    Assert.assertTrue(explain.contains("effectiveEfSearch:32"), explain);
    Assert.assertTrue(explain.contains("effectiveHnswUseRelativeDistance:false"), explain);
    Assert.assertTrue(explain.contains("effectiveHnswUseBoundedQueue:false"), explain);
  }

  @Test
  public void testBackendParamsAreClearedWhenConfigurationFailsPartway() {
    ConfigurableVectorReader mockReader = mock(ConfigurableVectorReader.class);
    Mockito.doThrow(new IllegalStateException("efSearch configuration failed"))
        .when(mockReader).setEfSearch(20);

    VectorSimilarityPredicate predicate = new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), new float[]{1.0f, 2.0f}, 1);
    VectorSearchParams params = new VectorSearchParams(8, false, null, null, 20, null, null);
    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(mockReader, predicate,
        100, params, null,
        createVectorIndexConfig("HNSW", VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN));

    IllegalStateException exception = Assert.expectThrows(IllegalStateException.class, operator::getBitmaps);
    Assert.assertEquals(exception.getMessage(), "efSearch configuration failed");
    verify(mockReader).setNprobe(8);
    verify(mockReader).setEfSearch(20);
    verify(mockReader).clearNprobe();
    verify(mockReader).clearEfSearch();
    verify(mockReader).clearUseRelativeDistance();
    verify(mockReader).clearUseBoundedQueue();
    verify(mockReader, never()).getDocIds(Mockito.any(float[].class), Mockito.anyInt(), Mockito.anyInt());
  }

  /// Interface combining VectorIndexReader and NprobeAware for mocking IVF_FLAT readers.
  interface NprobeAwareVectorReader extends VectorIndexReader, NprobeAware {
  }

  interface EfSearchAwareVectorReader extends VectorIndexReader, EfSearchAware {
  }

  interface ConfigurableVectorReader extends VectorIndexReader, NprobeAware, EfSearchAware {
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private ForwardIndexReader<?> createMockForwardIndexReader(float[][] vectors) {
    ForwardIndexReader mockReader = mock(ForwardIndexReader.class);
    ForwardIndexReaderContext mockContext = mock(ForwardIndexReaderContext.class);
    try {
      when(mockReader.createContext()).thenReturn(mockContext);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    when(mockReader.isSingleValue()).thenReturn(false);
    when(mockReader.isDictionaryEncoded()).thenReturn(false);
    when(mockReader.getStoredType()).thenReturn(DataType.FLOAT);

    for (int i = 0; i < vectors.length; i++) {
      when(mockReader.getFloatMV(Mockito.eq(i), Mockito.any())).thenReturn(vectors[i]);
    }
    return mockReader;
  }

  private VectorIndexConfig createVectorIndexConfig(String backendType,
      VectorIndexConfig.VectorDistanceFunction distanceFunction) {
    return new VectorIndexConfig(false, backendType, 2, 1, distanceFunction,
        Map.of("nlist", "4", "pqM", "2", "pqNbits", "8", "trainSampleSize", "16"));
  }

  /// When cosineDistance requested the distances of this search, the operator asks the index for them, matches the
  /// documents they cover and hands them over through the query's [VectorSearchDistances].
  @Test
  public void testHandsOverDistancesWhenRequested() {
    float[] queryVector = {1.0f, 2.0f, 3.0f};
    VectorIndexReader reader = mock(VectorIndexReader.class);
    Int2FloatMap distances = distances(1, 3, 5);
    when(reader.getCosineDistances(queryVector, 3, 100)).thenReturn(distances);
    VectorSearchDistances searchDistances = new VectorSearchDistances();
    VectorSearchDistances.Request request = searchDistances.request(reader, queryVector.clone());

    VectorSimilarityFilterOperator operator = newOperator(reader, queryVector, null);
    operator.setSearchDistances(searchDistances);

    Assert.assertEquals(operator.getBitmaps().reduce().toArray(), new int[]{1, 3, 5});
    Assert.assertSame(request.getDistances(), distances);
    verify(reader, never()).getDocIds(any(float[].class), anyInt(), anyInt());
  }

  /// Exact rerank selects rows by the exact forward-index distance, so the index's approximate distances are not handed
  /// over: the projection computes the exact ones.
  @Test
  public void testDoesNotHandOverDistancesWithExactRerank() {
    float[] queryVector = {1.0f, 0.0f};
    VectorIndexReader reader = mock(VectorIndexReader.class);
    when(reader.getDocIds(Mockito.eq(queryVector), Mockito.anyInt(), Mockito.anyInt()))
        .thenReturn(MutableRoaringBitmap.bitmapOf(0, 1));
    VectorSearchDistances searchDistances = new VectorSearchDistances();
    VectorSearchDistances.Request request = searchDistances.request(reader, queryVector.clone());
    ForwardIndexReader<?> forward = createMockForwardIndexReader(new float[][]{{0.9f, 0.1f}, {0.0f, 1.0f}});
    VectorSearchParams params = new VectorSearchParams(null, true, null, null, null, null, null);

    VectorSimilarityFilterOperator operator = new VectorSimilarityFilterOperator(reader,
        new VectorSimilarityPredicate(ExpressionContext.forIdentifier("embedding"), queryVector, 1), 10, params,
        forward);
    operator.setSearchDistances(searchDistances);

    Assert.assertEquals(operator.getBitmaps().reduce().toArray(), new int[]{0});
    Assert.assertNull(request.getDistances());
    verify(reader, never()).getCosineDistances(any(float[].class), anyInt(), anyInt());
  }

  /// Without a request, a search collects only doc ids, so queries that do not project cosineDistance pay nothing.
  @Test
  public void testDoesNotAskForDistancesWithoutRequest() {
    float[] queryVector = {1.0f, 2.0f, 3.0f};
    VectorIndexReader reader = mock(VectorIndexReader.class);
    when(reader.getDocIds(queryVector, 3, 100)).thenReturn(MutableRoaringBitmap.bitmapOf(1, 3, 5));
    VectorSearchDistances searchDistances = new VectorSearchDistances();
    searchDistances.request(reader, new float[]{9.0f, 9.0f, 9.0f});

    VectorSimilarityFilterOperator operator = newOperator(reader, queryVector, null);
    operator.setSearchDistances(searchDistances);

    Assert.assertEquals(operator.getBitmaps().reduce().toArray(), new int[]{1, 3, 5});
    verify(reader, never()).getCosineDistances(any(float[].class), anyInt(), anyInt());
  }

  /// An index that returns no distances still answers the filter through `getDocIds`.
  @Test
  public void testFallsBackToDocIdsWhenIndexReturnsNoDistances() {
    float[] queryVector = {1.0f, 2.0f, 3.0f};
    VectorIndexReader reader = mock(VectorIndexReader.class);
    when(reader.getCosineDistances(queryVector, 3, 100)).thenReturn(null);
    when(reader.getDocIds(queryVector, 3, 100)).thenReturn(MutableRoaringBitmap.bitmapOf(1, 3, 5));
    VectorSearchDistances searchDistances = new VectorSearchDistances();
    VectorSearchDistances.Request request = searchDistances.request(reader, queryVector);

    VectorSimilarityFilterOperator operator = newOperator(reader, queryVector, null);
    operator.setSearchDistances(searchDistances);

    Assert.assertEquals(operator.getBitmaps().reduce().toArray(), new int[]{1, 3, 5});
    Assert.assertNull(request.getDistances());
  }

  /// A filtered search hands over the distances of the filtered search.
  @Test
  public void testHandsOverDistancesOfFilteredSearch() {
    float[] queryVector = {1.0f, 2.0f, 3.0f};
    MutableRoaringBitmap requiredDocIds = MutableRoaringBitmap.bitmapOf(2, 4, 6, 8);
    FilterAwareVectorIndexReader reader = mock(FilterAwareVectorIndexReader.class);
    when(reader.supportsPreFilter()).thenReturn(true);
    Int2FloatMap distances = distances(4, 8);
    when(reader.getCosineDistances(any(float[].class), anyInt(), any(ImmutableRoaringBitmap.class)))
        .thenReturn(distances);
    VectorSearchDistances searchDistances = new VectorSearchDistances();
    VectorSearchDistances.Request request = searchDistances.request(reader, queryVector);

    VectorSimilarityFilterOperator operator = newOperator(reader, queryVector, requiredDocIds);
    operator.setSearchDistances(searchDistances);

    Assert.assertEquals(operator.getBitmaps().reduce().toArray(), new int[]{4, 8});
    Assert.assertSame(request.getDistances(), distances);
    verify(reader, never()).getDocIds(any(float[].class), anyInt(), any(ImmutableRoaringBitmap.class));
  }

  private static VectorSimilarityFilterOperator newOperator(VectorIndexReader reader, float[] queryVector,
      MutableRoaringBitmap requiredDocIds) {
    VectorSimilarityPredicate predicate =
        new VectorSimilarityPredicate(ExpressionContext.forIdentifier("embedding"), queryVector, 3);
    return new VectorSimilarityFilterOperator(reader, predicate, 100, VectorSearchParams.DEFAULT, null, null, false,
        requiredDocIds);
  }

  private static Int2FloatMap distances(int... docIds) {
    Int2FloatOpenHashMap distances = new Int2FloatOpenHashMap();
    for (int docId : docIds) {
      distances.put(docId, docId / 10f);
    }
    return distances;
  }
}
