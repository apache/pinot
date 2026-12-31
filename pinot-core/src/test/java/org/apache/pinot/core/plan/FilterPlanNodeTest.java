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
package org.apache.pinot.core.plan;

import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.predicate.IsNotNullPredicate;
import org.apache.pinot.common.request.context.predicate.IsNullPredicate;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.common.request.context.predicate.RegexpLikePredicate;
import org.apache.pinot.common.request.context.predicate.TextMatchPredicate;
import org.apache.pinot.common.request.context.predicate.VectorSimilarityPredicate;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.core.common.BlockDocIdIterator;
import org.apache.pinot.core.common.BlockDocIdSet;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.blocks.FilterBlock;
import org.apache.pinot.core.operator.filter.BaseFilterOperator;
import org.apache.pinot.core.operator.filter.ExactVectorScanFilterOperator;
import org.apache.pinot.core.operator.filter.VectorSimilarityFilterOperator;
import org.apache.pinot.core.operator.filter.predicate.BaseDictIdBasedRegexpLikePredicateEvaluator;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.segment.local.upsert.UpsertUtils;
import org.apache.pinot.segment.spi.Constants;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.creator.VectorIndexConfig;
import org.apache.pinot.segment.spi.index.mutable.ThreadSafeMutableRoaringBitmap;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.FilterAwareVectorIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReaderContext;
import org.apache.pinot.segment.spi.index.reader.InvertedIndexReader;
import org.apache.pinot.segment.spi.index.reader.NullValueVectorReader;
import org.apache.pinot.segment.spi.index.reader.TextIndexReader;
import org.apache.pinot.segment.spi.index.reader.VectorIndexReader;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


public class FilterPlanNodeTest {

  @DataProvider(name = "vectorFilterShapes")
  public Object[][] vectorFilterShapes() {
    FilterContext vectorFilter = FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), new float[]{1.0f, 0.0f}, 2));
    return new Object[][]{
        {vectorFilter},
        {FilterContext.forAnd(List.of(vectorFilter, FilterContext.CONSTANT_TRUE))},
        {FilterContext.forOr(List.of(vectorFilter, FilterContext.CONSTANT_FALSE))},
        {FilterContext.forNot(FilterContext.forNot(vectorFilter))}
    };
  }

  @DataProvider(name = "nestedVectorSubtreeShapes")
  public Object[][] nestedVectorSubtreeShapes() {
    return new Object[][]{{"AND"}, {"OR"}, {"NOT_OR"}};
  }

  @DataProvider(name = "nonVectorFilterShapes")
  public Object[][] nonVectorFilterShapes() {
    return new Object[][]{{FilterContext.CONSTANT_TRUE}, {null}};
  }

  @Test(dataProvider = "nonVectorFilterShapes")
  public void testNonVectorPlansApplyTheSnapshotUnchanged(FilterContext filter) {
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(metadata.isMutableSegment()).thenReturn(true);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(filter);
    MutableRoaringBitmap snapshot = bitmapOf(1, 3);
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(snapshot);

    Assert.assertEquals(getFilteredDocIds(new FilterPlanNode(segmentContext, queryContext).run()), bitmapOf(1, 3));
    verify(metadata, never()).isMutableSegment();
  }

  /// A snapshot that has every document does not restrict a sealed segment, so the filter matches all the documents. On
  /// a consuming segment it is applied, because a newer document can replace one in the snapshot.
  @Test(dataProvider = "nonVectorFilterShapes")
  public void testSnapshotWithEveryDocument(FilterContext filter) {
    BaseFilterOperator sealedOperator = planWithEveryDocumentInSnapshot(filter, false);
    assertTrue(sealedOperator.isResultMatchingAll());
    assertEquals(sealedOperator.getNumMatchingDocs(), 4);

    BaseFilterOperator consumingOperator = planWithEveryDocumentInSnapshot(filter, true);
    assertFalse(consumingOperator.isResultMatchingAll());
    assertEquals(getFilteredDocIds(consumingOperator), bitmapOf(0, 1, 2, 3));
  }

  private static BaseFilterOperator planWithEveryDocumentInSnapshot(@Nullable FilterContext filter,
      boolean isMutableSegment) {
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(metadata.isMutableSegment()).thenReturn(isMutableSegment);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(filter);
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(0, 1, 2, 3));
    return new FilterPlanNode(segmentContext, queryContext).run();
  }

  /// A snapshot that has every document does not restrict the candidates of a vector search on a sealed segment, so the
  /// search runs as without a snapshot. On a consuming segment the candidates are restricted to the snapshot.
  @Test
  public void testSnapshotWithEveryDocumentRestrictsVectorSearchOnlyOnConsumingSegment() {
    float[] queryVector = {1.0f, 0.0f};
    FilterAwareVectorIndexReader vectorReader = mock(FilterAwareVectorIndexReader.class);
    when(vectorReader.supportsPreFilter()).thenReturn(true);
    when(vectorReader.getDocIds(eq(queryVector), eq(2), Mockito.anyInt())).thenReturn(bitmapOf(0, 1));
    when(vectorReader.getDocIds(eq(queryVector), eq(2), any(ImmutableRoaringBitmap.class))).thenReturn(bitmapOf(2, 3));
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), queryVector, 2)));
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(0, 1, 2, 3));

    assertEquals(getFilteredDocIds(new FilterPlanNode(segmentContext, queryContext).run()), bitmapOf(0, 1));

    when(metadata.isMutableSegment()).thenReturn(true);
    assertEquals(getFilteredDocIds(new FilterPlanNode(segmentContext, queryContext).run()), bitmapOf(2, 3));
  }

  @Test(dataProvider = "nestedVectorSubtreeShapes")
  public void testNestedVectorSimilaritySubtreeIsNeverMaterializedAsMetadata(String shape) {
    FilterAwareVectorIndexReader directVectorReader = mock(FilterAwareVectorIndexReader.class);
    FilterAwareVectorIndexReader nestedVectorReader = mock(FilterAwareVectorIndexReader.class);
    when(directVectorReader.supportsPreFilter()).thenReturn(true);
    when(nestedVectorReader.supportsPreFilter()).thenReturn(true);
    when(nestedVectorReader.getDocIds(Mockito.any(float[].class), Mockito.anyInt(),
        any(ImmutableRoaringBitmap.class))).thenReturn(bitmapOf(1));
    DataSource directVectorDataSource = mock(DataSource.class);
    DataSource nestedVectorDataSource = mock(DataSource.class);
    when(directVectorDataSource.getVectorIndex()).thenReturn(directVectorReader);
    when(nestedVectorDataSource.getVectorIndex()).thenReturn(nestedVectorReader);
    DataSource metadataDataSource = mock(DataSource.class);
    NullValueVectorReader nullValueVectorReader = mock(NullValueVectorReader.class);
    when(nullValueVectorReader.getNullBitmap(Mockito.anyInt())).thenReturn(bitmapOf(1));
    when(metadataDataSource.getNullValueVector()).thenReturn(nullValueVectorReader);

    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(1_000);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embeddingA", null)).thenReturn(directVectorDataSource);
    when(segment.getDataSource("embeddingB", null)).thenReturn(nestedVectorDataSource);
    when(segment.getDataSource("tenant", null)).thenReturn(metadataDataSource);

    FilterContext directVector = FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embeddingA"), new float[]{1.0f, 0.0f}, 2));
    FilterContext nestedVector = FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embeddingB"), new float[]{1.0f, 0.0f}, 2));
    FilterContext metadataFilter = FilterContext.forPredicate(
        new IsNullPredicate(ExpressionContext.forIdentifier("tenant")));
    FilterContext nestedSubtree;
    switch (shape) {
      case "AND":
        nestedSubtree = FilterContext.forAnd(List.of(nestedVector, metadataFilter));
        break;
      case "OR":
        nestedSubtree = FilterContext.forOr(List.of(nestedVector, metadataFilter));
        break;
      case "NOT_OR":
        nestedSubtree = FilterContext.forNot(FilterContext.forOr(List.of(nestedVector, metadataFilter)));
        break;
      default:
        throw new IllegalStateException("Unexpected shape: " + shape);
    }
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forAnd(List.of(directVector, nestedSubtree)));

    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(0, 1, 2, 3));
    new FilterPlanNode(segmentContext, queryContext).run();

    verify(nestedVectorReader, never()).getDocIds(Mockito.any(float[].class), Mockito.anyInt(), Mockito.anyInt());
    verify(nestedVectorReader, never()).getDocIds(Mockito.any(float[].class), Mockito.anyInt(),
        any(ImmutableRoaringBitmap.class));
    verify(directVectorReader, never()).getDocIds(Mockito.any(float[].class), Mockito.anyInt(),
        any(ImmutableRoaringBitmap.class));
  }

  @Test
  public void testNestedNotVectorIsNotPushedIntoSiblingCandidateScope() {
    float[] directQuery = {1.0f, 0.0f};
    float[] nestedQuery = {0.0f, 1.0f};
    FilterAwareVectorIndexReader directVectorReader = mock(FilterAwareVectorIndexReader.class);
    FilterAwareVectorIndexReader nestedVectorReader = mock(FilterAwareVectorIndexReader.class);
    when(directVectorReader.supportsPreFilter()).thenReturn(true);
    when(nestedVectorReader.supportsPreFilter()).thenReturn(true);
    when(directVectorReader.getDocIds(eq(directQuery), eq(1), any(ImmutableRoaringBitmap.class)))
        .thenReturn(bitmapOf(0));
    when(nestedVectorReader.getDocIds(eq(nestedQuery), eq(1), any(ImmutableRoaringBitmap.class)))
        .thenReturn(bitmapOf(0));
    DataSource directDataSource = mock(DataSource.class);
    DataSource nestedDataSource = mock(DataSource.class);
    when(directDataSource.getVectorIndex()).thenReturn(directVectorReader);
    when(nestedDataSource.getVectorIndex()).thenReturn(nestedVectorReader);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(3);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embeddingA", null)).thenReturn(directDataSource);
    when(segment.getDataSource("embeddingB", null)).thenReturn(nestedDataSource);
    FilterContext directVector = FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embeddingA"), directQuery, 1));
    FilterContext nestedVector = FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embeddingB"), nestedQuery, 1));
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(
        FilterContext.forAnd(List.of(directVector, FilterContext.forNot(nestedVector))));
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(0, 1));

    Assert.assertTrue(getFilteredDocIds(new FilterPlanNode(segmentContext, queryContext).run()).isEmpty());
    ArgumentCaptor<ImmutableRoaringBitmap> directScope = ArgumentCaptor.forClass(ImmutableRoaringBitmap.class);
    verify(directVectorReader).getDocIds(eq(directQuery), eq(1), directScope.capture());
    Assert.assertEquals(directScope.getValue(), bitmapOf(0, 1),
        "NOT(vector) is a result predicate, not metadata that may narrow its sibling's top-K corpus");
  }

  @Test(dataProvider = "vectorFilterShapes")
  public void testRequiredDocIdSnapshotReachesVectorCandidatesForAllBooleanShapes(FilterContext filter) {
    float[] queryVector = {1.0f, 0.0f};
    FilterAwareVectorIndexReader vectorReader = mock(FilterAwareVectorIndexReader.class);
    when(vectorReader.supportsPreFilter()).thenReturn(true);
    when(vectorReader.getDocIds(eq(queryVector), eq(2), Mockito.anyInt())).thenReturn(bitmapOf(0, 1));
    when(vectorReader.getDocIds(eq(queryVector), eq(2), any(ImmutableRoaringBitmap.class)))
        .thenReturn(bitmapOf(2, 3));

    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);

    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(filter);
    SegmentContext segmentContext = new SegmentContext(segment);
    MutableRoaringBitmap snapshot = bitmapOf(2, 3);
    segmentContext.setDocIdsSnapshot(snapshot);

    BaseFilterOperator operator = new FilterPlanNode(segmentContext, queryContext).run();
    Assert.assertEquals(getFilteredDocIds(operator), bitmapOf(2, 3));

    ArgumentCaptor<ImmutableRoaringBitmap> filterCaptor = ArgumentCaptor.forClass(ImmutableRoaringBitmap.class);
    verify(vectorReader).getDocIds(eq(queryVector), eq(2), filterCaptor.capture());
    Assert.assertEquals(filterCaptor.getValue(), bitmapOf(2, 3));
    verify(vectorReader, never()).getDocIds(eq(queryVector), eq(2), Mockito.anyInt());
  }

  @Test
  public void testEmptyDocIdSnapshotSkipsVectorReader() {
    FilterAwareVectorIndexReader vectorReader = mock(FilterAwareVectorIndexReader.class);
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);

    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), new float[]{1.0f, 0.0f}, 2)));
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(new MutableRoaringBitmap());

    Assert.assertTrue(getFilteredDocIds(new FilterPlanNode(segmentContext, queryContext).run()).isEmpty());
    verifyNoInteractions(vectorReader);
  }

  @Test
  public void testNullDocIdSnapshotPreservesUnfilteredVectorSearch() {
    float[] queryVector = {1.0f, 0.0f};
    FilterAwareVectorIndexReader vectorReader = mock(FilterAwareVectorIndexReader.class);
    when(vectorReader.getDocIds(eq(queryVector), eq(2), Mockito.anyInt())).thenReturn(bitmapOf(0, 1));
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);

    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), queryVector, 2)));

    Assert.assertEquals(getFilteredDocIds(new FilterPlanNode(new SegmentContext(segment), queryContext).run()),
        bitmapOf(0, 1));
    verify(vectorReader).getDocIds(eq(queryVector), eq(2), Mockito.anyInt());
    verify(vectorReader, never()).getDocIds(eq(queryVector), eq(2), any(ImmutableRoaringBitmap.class));
  }

  @Test
  public void testRequiredDocIdSnapshotPreservesNotSemantics() {
    float[] queryVector = {1.0f, 0.0f};
    FilterAwareVectorIndexReader vectorReader = mock(FilterAwareVectorIndexReader.class);
    when(vectorReader.supportsPreFilter()).thenReturn(true);
    when(vectorReader.getDocIds(eq(queryVector), eq(2), any(ImmutableRoaringBitmap.class)))
        .thenReturn(bitmapOf(2));
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);
    QueryContext queryContext = mock(QueryContext.class);
    FilterContext vectorFilter = FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), queryVector, 2));
    when(queryContext.getFilter()).thenReturn(FilterContext.forNot(vectorFilter));
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(2, 3));

    Assert.assertEquals(getFilteredDocIds(new FilterPlanNode(segmentContext, queryContext).run()), bitmapOf(3));
    verify(vectorReader, never()).getDocIds(eq(queryVector), eq(2), Mockito.anyInt());
  }

  @Test
  public void testNonRestrictedMetadataScopePreservesAdaptivePostFilterBehavior() {
    float[] queryVector = {1.0f, 0.0f};
    FilterAwareVectorIndexReader vectorReader = mock(FilterAwareVectorIndexReader.class);
    when(vectorReader.supportsPreFilter()).thenReturn(true);
    when(vectorReader.getDocIds(eq(queryVector), eq(2), Mockito.anyInt())).thenReturn(bitmapOf(0, 1));

    DataSource vectorDataSource = mock(DataSource.class);
    when(vectorDataSource.getVectorIndex()).thenReturn(vectorReader);
    DataSource metadataDataSource = mock(DataSource.class);
    NullValueVectorReader nullValueVectorReader = mock(NullValueVectorReader.class);
    when(nullValueVectorReader.getNullBitmap(Mockito.anyInt())).thenReturn(bitmapOf(2, 3));
    when(metadataDataSource.getNullValueVector()).thenReturn(nullValueVectorReader);

    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(vectorDataSource);
    when(segment.getDataSource("tenant", null)).thenReturn(metadataDataSource);

    FilterContext vectorFilter = FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), queryVector, 2));
    FilterContext metadataFilter = FilterContext.forPredicate(
        new IsNullPredicate(ExpressionContext.forIdentifier("tenant")));
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forAnd(List.of(vectorFilter, metadataFilter)));

    Assert.assertTrue(getFilteredDocIds(new FilterPlanNode(new SegmentContext(segment), queryContext).run()).isEmpty());
    verify(vectorReader).getDocIds(eq(queryVector), eq(2), Mockito.anyInt());
    verify(vectorReader, never()).getDocIds(eq(queryVector), eq(2), any(ImmutableRoaringBitmap.class));
  }

  @Test
  public void testPlannerSelectsExactAllowedDocFallbackForNonFilterAwareReader() {
    float[] queryVector = {1.0f, 0.0f};
    VectorIndexReader vectorReader = mock(VectorIndexReader.class);
    ForwardIndexReader<?> forwardIndexReader = createMockForwardIndexReader(new float[][]{
        {1.0f, 0.0f}, {1.0f, 0.0f}, {0.0f, 1.0f}, {0.0f, -1.0f}
    });
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    Mockito.doReturn(forwardIndexReader).when(dataSource).getForwardIndex();
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(metadata.isMutableSegment()).thenReturn(true);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), queryVector, 2)));
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(2, 3));

    BaseFilterOperator operator = new FilterPlanNode(segmentContext, queryContext).run();
    Assert.assertEquals(getFilteredDocIds(operator), bitmapOf(2, 3));
    verify(vectorReader, never()).getDocIds(any(float[].class), eq(2), Mockito.anyInt());
    verify(forwardIndexReader, never()).getFloatMV(eq(0), any());
    verify(forwardIndexReader, never()).getFloatMV(eq(1), any());
    verify(forwardIndexReader).getFloatMV(eq(2), any());
    verify(forwardIndexReader).getFloatMV(eq(3), any());
    ExactVectorScanFilterOperator exactScan = findOperator(operator, ExactVectorScanFilterOperator.class);
    Assert.assertNotNull(exactScan,
        "Planner must select the exact scan operator when the reader cannot restrict its search");
    String explain = exactScan.toExplainString();
    Assert.assertTrue(explain.contains("fallbackReason:mutable_vector_index_not_filter_aware"), explain);
    Assert.assertTrue(explain.contains("requiredDocIdFilterApplied:true"), explain);
    Assert.assertTrue(explain.contains("requiredDocIdFilterCardinality:2"), explain);
  }

  @Test
  @SuppressWarnings({"rawtypes", "unchecked"})
  public void testMutableSparseRequiredScopeSelectsExactScan() {
    int numDocs = 100_000;
    float[] queryVector = {1.0f, 0.0f};
    FilterAwareVectorIndexReader vectorReader = mock(FilterAwareVectorIndexReader.class);
    when(vectorReader.supportsPreFilter()).thenReturn(true);
    ForwardIndexReader forwardIndexReader = mock(ForwardIndexReader.class);
    ForwardIndexReaderContext context = mock(ForwardIndexReaderContext.class);
    when(forwardIndexReader.createContext()).thenReturn(context);
    when(forwardIndexReader.getFloatMV(Mockito.anyInt(), any())).thenAnswer(invocation -> {
      int docId = invocation.getArgument(0);
      if (docId == 50_003) {
        return new float[]{1.0f, 0.0f};
      }
      if (docId == 99_991) {
        return new float[]{0.9f, 0.0f};
      }
      return new float[]{0.0f, 1.0f};
    });
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    Mockito.doReturn(forwardIndexReader).when(dataSource).getForwardIndex();
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(numDocs);
    when(metadata.isMutableSegment()).thenReturn(true);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), queryVector, 2)));
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(17, 50_003, 99_991));

    BaseFilterOperator operator = new FilterPlanNode(segmentContext, queryContext).run();
    Assert.assertEquals(getFilteredDocIds(operator), bitmapOf(50_003, 99_991));
    verify(vectorReader, never()).getDocIds(any(float[].class), Mockito.anyInt(), Mockito.anyInt());
    verify(vectorReader, never()).getDocIds(any(float[].class), Mockito.anyInt(),
        any(ImmutableRoaringBitmap.class));
    verify(forwardIndexReader).getFloatMV(eq(17), any());
    verify(forwardIndexReader).getFloatMV(eq(50_003), any());
    verify(forwardIndexReader).getFloatMV(eq(99_991), any());
    verify(forwardIndexReader, never()).getFloatMV(eq(0), any());
    ExactVectorScanFilterOperator exactScan = findOperator(operator, ExactVectorScanFilterOperator.class);
    Assert.assertNotNull(exactScan);
    String explain = exactScan.toExplainString();
    Assert.assertTrue(explain.contains("fallbackReason:required_doc_ids_strategy_exact_scan"), explain);
    Assert.assertTrue(explain.contains("requiredDocIdFilterCardinality:3"), explain);
  }

  @Test
  public void testMutableHighCardinalityRequiredScopeUsesPreFilterInsteadOfPostFilter() {
    int numDocs = 10_000;
    float[] queryVector = {1.0f, 0.0f};
    FilterAwareVectorIndexReader vectorReader = mock(FilterAwareVectorIndexReader.class);
    when(vectorReader.supportsPreFilter()).thenReturn(true);
    when(vectorReader.getDocIds(eq(queryVector), eq(2), any(ImmutableRoaringBitmap.class)))
        .thenReturn(bitmapOf(4_998, 4_999));
    ForwardIndexReader<?> forwardIndexReader = mock(ForwardIndexReader.class);
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    Mockito.doReturn(forwardIndexReader).when(dataSource).getForwardIndex();
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(numDocs);
    when(metadata.isMutableSegment()).thenReturn(true);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), queryVector, 2)));
    MutableRoaringBitmap requiredDocIds = new MutableRoaringBitmap();
    requiredDocIds.add(0L, 5_000L);
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(requiredDocIds);

    BaseFilterOperator operator = new FilterPlanNode(segmentContext, queryContext).run();
    Assert.assertEquals(getFilteredDocIds(operator), bitmapOf(4_998, 4_999));
    ArgumentCaptor<ImmutableRoaringBitmap> requiredScope =
        ArgumentCaptor.forClass(ImmutableRoaringBitmap.class);
    verify(vectorReader).getDocIds(eq(queryVector), eq(2), requiredScope.capture());
    Assert.assertEquals(requiredScope.getValue().getCardinality(), 5_000);
    Assert.assertTrue(requiredScope.getValue().contains(4_999));
    verify(vectorReader, never()).getDocIds(eq(queryVector), eq(2), Mockito.anyInt());
    verifyNoInteractions(forwardIndexReader);
    Assert.assertNull(findOperator(operator, ExactVectorScanFilterOperator.class));
    VectorSimilarityFilterOperator filteredAnn = findOperator(operator, VectorSimilarityFilterOperator.class);
    Assert.assertNotNull(filteredAnn);
    Assert.assertTrue(filteredAnn.toExplainString().contains("searchMode:FILTER_THEN_ANN"));
  }

  @Test
  public void testMutableSparseRequiredScopeWithoutForwardIndexRetainsPreFilter() {
    int numDocs = 100_000;
    float[] queryVector = {1.0f, 0.0f};
    FilterAwareVectorIndexReader vectorReader = mock(FilterAwareVectorIndexReader.class);
    when(vectorReader.supportsPreFilter()).thenReturn(true);
    when(vectorReader.getDocIds(eq(queryVector), eq(1), any(ImmutableRoaringBitmap.class)))
        .thenReturn(bitmapOf(50_003));
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(numDocs);
    when(metadata.isMutableSegment()).thenReturn(true);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), queryVector, 1)));
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(17, 50_003, 99_991));

    BaseFilterOperator operator = new FilterPlanNode(segmentContext, queryContext).run();
    Assert.assertEquals(getFilteredDocIds(operator), bitmapOf(50_003));
    ArgumentCaptor<ImmutableRoaringBitmap> requiredScope =
        ArgumentCaptor.forClass(ImmutableRoaringBitmap.class);
    verify(vectorReader).getDocIds(eq(queryVector), eq(1), requiredScope.capture());
    Assert.assertEquals(requiredScope.getValue(), bitmapOf(17, 50_003, 99_991));
    verify(vectorReader, never()).getDocIds(eq(queryVector), eq(1), Mockito.anyInt());
    Assert.assertNull(findOperator(operator, ExactVectorScanFilterOperator.class));
    VectorSimilarityFilterOperator filteredAnn = findOperator(operator, VectorSimilarityFilterOperator.class);
    Assert.assertNotNull(filteredAnn);
    Assert.assertTrue(filteredAnn.toExplainString().contains("searchMode:FILTER_THEN_ANN"));
  }

  @Test(expectedExceptions = IllegalStateException.class,
      expectedExceptionsMessageRegExp = ".*required candidate doc IDs.*no forward index.*")
  public void testPlannerFailsWhenRequiredFilterCannotBeHonored() {
    VectorIndexReader vectorReader = mock(VectorIndexReader.class);
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getVectorIndex()).thenReturn(vectorReader);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(4);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("embedding", null)).thenReturn(dataSource);
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forPredicate(new VectorSimilarityPredicate(
        ExpressionContext.forIdentifier("embedding"), new float[]{1.0f, 0.0f}, 2)));
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(2, 3));

    new FilterPlanNode(segmentContext, queryContext).run();
  }

  @Test
  public void testConsistentSnapshot()
      throws Exception {
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata meta = mock(SegmentMetadata.class);
    when(segment.getSegmentMetadata()).thenReturn(meta);
    ThreadSafeMutableRoaringBitmap bitmap = new ThreadSafeMutableRoaringBitmap();
    when(segment.getValidDocIds()).thenReturn(bitmap);
    AtomicInteger numDocs = new AtomicInteger(0);
    when(meta.getTotalDocs()).then((Answer<Integer>) invocationOnMock -> numDocs.get());
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(null);

    numDocs.set(3);
    bitmap.add(0);
    bitmap.add(1);
    bitmap.add(2);

    // Continuously update the last value by moving it one doc id forward
    // Follow the order of MutableIndexSegmentImpl: first add the row, update the doc count and then change the
    // validDocId bitmap
    Thread updater = new Thread(() -> {
      for (int i = 3; i < 10_000_000; i++) {
        numDocs.incrementAndGet();
        bitmap.replace(i - 2, i);
      }
    });
    updater.start();

    // Result should be invariant - always exactly 3 docs
    for (int i = 0; i < 10_000; i++) {
      SegmentContext segmentContext = new SegmentContext(segment);
      segmentContext.setDocIdsSnapshot(UpsertUtils.getQueryableDocIdsSnapshotFromSegment(segment));
      assertEquals(getNumberOfFilteredDocs(segmentContext, queryContext), 3);
    }

    updater.join();
  }

  /// Without a consistent upsert view, a consuming segment marks a row valid before adding it, so the snapshot can hold
  /// documents past the count.
  @Test
  public void testSnapshotTrimmedToNumDocs() {
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(3);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    SegmentContext segmentContext = new SegmentContext(segment);
    segmentContext.setDocIdsSnapshot(bitmapOf(0, 2, 3, 4));
    assertEquals(getFilteredDocIds(new FilterPlanNode(segmentContext, mock(QueryContext.class)).run()), bitmapOf(0, 2));
  }

  /// A plan given the number of documents covers those documents, however many the segment holds when it runs.
  @Test
  public void testGivenNumDocs() {
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(5);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    SegmentContext segmentContext = new SegmentContext(segment);
    QueryContext queryContext = mock(QueryContext.class);

    FilterPlanNode filterPlanNode = new FilterPlanNode(segmentContext, queryContext, null, 3);
    assertEquals(getFilteredDocIds(filterPlanNode.run()), bitmapOf(0, 1, 2));
    assertEquals(filterPlanNode.getNumDocs(), 3);

    filterPlanNode = new FilterPlanNode(segmentContext, queryContext);
    assertEquals(getFilteredDocIds(filterPlanNode.run()), bitmapOf(0, 1, 2, 3, 4));
    assertEquals(filterPlanNode.getNumDocs(), 5);
  }

  @Test
  public void testMutableVectorFallbackReasonForUnsupportedBackend()
      throws Exception {
    Method method = FilterPlanNode.class.getDeclaredMethod("getVectorFallbackReason", VectorIndexConfig.class,
        boolean.class);
    method.setAccessible(true);

    VectorIndexConfig config = new VectorIndexConfig(false, "IVF_FLAT", 4, 1,
        VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN, java.util.Map.of("nlist", "2"));

    String reason = (String) method.invoke(null, config, true);
    assertEquals(reason, "ivf_flat_mutable_segment_unavailable");
  }

  @Test
  public void testMutableIvfPqVectorFallbackReasonForUnsupportedBackend()
      throws Exception {
    Method method = FilterPlanNode.class.getDeclaredMethod("getVectorFallbackReason", VectorIndexConfig.class,
        boolean.class);
    method.setAccessible(true);

    VectorIndexConfig config = new VectorIndexConfig(false, "IVF_PQ", 4, 1,
        VectorIndexConfig.VectorDistanceFunction.EUCLIDEAN,
        java.util.Map.of("nlist", "2", "pqM", "2", "pqNbits", "8"));

    String reason = (String) method.invoke(null, config, true);
    assertEquals(reason, "ivf_pq_mutable_segment_unavailable");
  }

  @Test
  public void testMutableVectorFallbackReasonForMissingIndex()
      throws Exception {
    Method method = FilterPlanNode.class.getDeclaredMethod("getVectorFallbackReason", VectorIndexConfig.class,
        boolean.class);
    method.setAccessible(true);

    String reason = (String) method.invoke(null, null, true);
    assertEquals(reason, "vector_index_missing_on_mutable_segment");
  }

  @DataProvider(name = "nullValueVectorsWithoutNulls")
  public Object[][] nullValueVectorsWithoutNulls() {
    NullValueVectorReader emptyNullValueVector = mock(NullValueVectorReader.class);
    when(emptyNullValueVector.getNullBitmap(Mockito.anyInt())).thenReturn(bitmapOf());
    return new Object[][]{{null}, {emptyNullValueVector}};
  }

  /// A column without any null row gives the null checks a constant answer, whether the segment has no null value
  /// vector for the column or an empty one. The callers that look for a match-all or empty filter (for example to
  /// aggregate from the dictionary) only see it when the planner returns the constant operator.
  @Test(dataProvider = "nullValueVectorsWithoutNulls")
  public void testNullChecksAreConstantOnColumnWithoutNulls(@Nullable NullValueVectorReader nullValueVector) {
    assertTrue(planNullCheck(nullValueVector, false).isResultEmpty());
    assertTrue(planNullCheck(nullValueVector, true).isResultMatchingAll());
  }

  @Test
  public void testNullChecksReadTheNullValueVectorOnColumnWithNulls() {
    NullValueVectorReader nullValueVector = mock(NullValueVectorReader.class);
    when(nullValueVector.getNullBitmap(Mockito.anyInt())).thenReturn(bitmapOf(1, 3));

    BaseFilterOperator isNull = planNullCheck(nullValueVector, false);
    assertFalse(isNull.isResultEmpty());
    assertEquals(getFilteredDocIds(isNull), bitmapOf(1, 3));

    BaseFilterOperator isNotNull = planNullCheck(nullValueVector, true);
    assertFalse(isNotNull.isResultMatchingAll());
    assertEquals(getFilteredDocIds(isNotNull), bitmapOf(0, 2, 4));
  }

  /// A consuming segment can refresh a text index while the plan is built. The predicates on the index search the
  /// documents the first of them found searchable.
  @Test
  public void testTextMatchPredicatesShareSearchableDocs() {
    // Document 6 matches, document 7 does not
    IndexSegment segment = segmentWithRefreshedTextIndex(0, 2, 6);
    FilterContext textMatch =
        FilterContext.forPredicate(new TextMatchPredicate(ExpressionContext.forIdentifier("title"), "usb"));
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(FilterContext.forOr(List.of(textMatch, FilterContext.forNot(textMatch))));

    BaseFilterOperator operator = new FilterPlanNode(new SegmentContext(segment), queryContext).run();
    assertEquals(getFilteredDocIds(operator), bitmapOf(0, 1, 2, 3, 4, 5));
  }

  /// The predicates on a column within an AND are planned as one filter, which searches the documents the filter
  /// planned before it on the index found searchable.
  @Test
  public void testTextMatchConjunctionSharesSearchableDocs() {
    // Document 6 matches, document 7 does not
    IndexSegment segment = segmentWithRefreshedTextIndex(0, 2, 6);
    ExpressionContext title = ExpressionContext.forIdentifier("title");
    FilterContext usb = FilterContext.forPredicate(new TextMatchPredicate(title, "usb"));
    FilterContext hub = FilterContext.forPredicate(new TextMatchPredicate(title, "hub"));
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(
        FilterContext.forOr(List.of(FilterContext.forNot(usb), FilterContext.forAnd(List.of(usb, hub)))));

    BaseFilterOperator operator = new FilterPlanNode(new SegmentContext(segment), queryContext).run();
    assertEquals(getFilteredDocIds(operator), bitmapOf(0, 1, 2, 3, 4, 5));
  }

  /// A consuming segment can also refresh a text index between two plans. The plan of a sub-filter searches the
  /// documents that the plans before it found searchable.
  @Test
  public void testSubFilterPlansShareSearchableDocs() {
    IndexSegment segment = segmentWithRefreshedTextIndex(0, 1, 2, 3, 4, 5, 6, 7);
    FilterContext textMatch =
        FilterContext.forPredicate(new TextMatchPredicate(ExpressionContext.forIdentifier("title"), "usb"));
    FilterContext textMatchOrNot = FilterContext.forOr(List.of(textMatch, FilterContext.forNot(textMatch)));

    FilterPlanNode mainFilterPlan = new FilterPlanNode(new SegmentContext(segment), mock(QueryContext.class));
    assertEquals(getFilteredDocIds(mainFilterPlan.run()), bitmapOf(0, 1, 2, 3, 4, 5, 6, 7));
    assertEquals(getFilteredDocIds(new FilterPlanNode(mainFilterPlan, textMatchOrNot).run()),
        bitmapOf(0, 1, 2, 3, 4, 5));
    assertEquals(getFilteredDocIds(new FilterPlanNode(mainFilterPlan, textMatch).run()), bitmapOf(0, 1, 2, 3, 4, 5));
  }

  /// Returns a segment of 8 documents with a text index on the column `title`, in which every search matches the given
  /// documents. The index searches 6 documents when it is first read and 8 afterwards.
  private static IndexSegment segmentWithRefreshedTextIndex(int... matchingDocIds) {
    AtomicInteger searchableDocCount = new AtomicInteger(6);
    TextIndexReader textIndexReader = new TextIndexReader() {
      @Override
      public ImmutableRoaringBitmap getDictIds(String searchQuery) {
        throw new UnsupportedOperationException();
      }

      @Override
      public MutableRoaringBitmap getDocIds(String searchQuery, int numDocs) {
        MutableRoaringBitmap docIds = bitmapOf(matchingDocIds);
        RoaringBitmapUtils.truncate(docIds, numDocs);
        return docIds;
      }

      @Override
      public int getSearchableDocCount() {
        return searchableDocCount.getAndSet(8);
      }

      @Override
      public void close() {
      }
    };
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getTextIndex()).thenReturn(textIndexReader);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(8);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("title", null)).thenReturn(dataSource);
    return segment;
  }

  /// Plans `col IS NULL` or `col IS NOT NULL` on a segment of 5 documents.
  private static BaseFilterOperator planNullCheck(@Nullable NullValueVectorReader nullValueVector,
      boolean isNotNull) {
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getNullValueVector()).thenReturn(nullValueVector);
    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata metadata = mock(SegmentMetadata.class);
    when(metadata.getTotalDocs()).thenReturn(5);
    when(segment.getSegmentMetadata()).thenReturn(metadata);
    when(segment.getDataSource("col", null)).thenReturn(dataSource);

    ExpressionContext column = ExpressionContext.forIdentifier("col");
    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(
        FilterContext.forPredicate(isNotNull ? new IsNotNullPredicate(column) : new IsNullPredicate(column)));
    return new FilterPlanNode(new SegmentContext(segment), queryContext).run();
  }

  private int getNumberOfFilteredDocs(SegmentContext segmentContext, QueryContext queryContext) {
    FilterPlanNode node = new FilterPlanNode(segmentContext, queryContext);
    BaseFilterOperator op = node.run();
    int numDocsFiltered = 0;
    FilterBlock block = op.nextBlock();
    BlockDocIdSet blockIds = block.getBlockDocIdSet();
    BlockDocIdIterator it = blockIds.iterator();
    while (it.next() != Constants.EOF) {
      numDocsFiltered++;
    }
    return numDocsFiltered;
  }

  private static MutableRoaringBitmap getFilteredDocIds(BaseFilterOperator operator) {
    MutableRoaringBitmap docIds = new MutableRoaringBitmap();
    BlockDocIdIterator iterator = operator.nextBlock().getBlockDocIdSet().iterator();
    int docId;
    while ((docId = iterator.next()) != Constants.EOF) {
      docIds.add(docId);
    }
    return docIds;
  }

  /// Finds the first operator of the given type in the plan tree, or null when the plan contains none.
  @Nullable
  private static <T> T findOperator(Operator operator, Class<T> operatorClass) {
    if (operatorClass.isInstance(operator)) {
      return operatorClass.cast(operator);
    }
    List<? extends Operator> children = operator.getChildOperators();
    if (children != null) {
      for (Operator child : children) {
        if (child != null) {
          T found = findOperator(child, operatorClass);
          if (found != null) {
            return found;
          }
        }
      }
    }
    return null;
  }

  private static MutableRoaringBitmap bitmapOf(int... docIds) {
    MutableRoaringBitmap bitmap = new MutableRoaringBitmap();
    bitmap.add(docIds);
    return bitmap;
  }


  @SuppressWarnings({"rawtypes", "unchecked"})
  private static ForwardIndexReader<?> createMockForwardIndexReader(float[][] vectors) {
    ForwardIndexReader mockReader = mock(ForwardIndexReader.class);
    ForwardIndexReaderContext context = mock(ForwardIndexReaderContext.class);
    when(mockReader.createContext()).thenReturn(context);
    for (int i = 0; i < vectors.length; i++) {
      when(mockReader.getFloatMV(Mockito.eq(i), Mockito.any())).thenReturn(vectors[i]);
    }
    return mockReader;
  }

  @Test
  public void regexpLikeUsesIFSTEvaluatorWhenIFSTAndInvertedAvailable()
      throws Exception {
    PredicateEvaluator evaluator = runRegexpLikeAndGetEvaluator(
        true, true, false, true, false, true);
    assertTrue(evaluator.isDictionaryBased());
    assertTrue(evaluator instanceof BaseDictIdBasedRegexpLikePredicateEvaluator);
  }

  @Test
  public void regexpLikeFallsBackToRawWhenIFSTPresentButNoDictConsumer()
      throws Exception {
    PredicateEvaluator evaluator = runRegexpLikeAndGetEvaluator(
        true, true, false, true, false, false);
    assertFalse(evaluator.isDictionaryBased());
  }

  @Test
  public void regexpLikeUsesFSTEvaluatorWhenFSTAndInvertedAvailable()
      throws Exception {
    PredicateEvaluator evaluator = runRegexpLikeAndGetEvaluator(
        false, false, true, true, false, true);
    assertTrue(evaluator.isDictionaryBased());
    assertTrue(evaluator instanceof BaseDictIdBasedRegexpLikePredicateEvaluator);
  }

  @Test
  public void regexpLikeFallsBackToRawWhenFSTPresentButNoDictConsumer()
      throws Exception {
    PredicateEvaluator evaluator = runRegexpLikeAndGetEvaluator(
        false, false, true, true, false, false);
    assertFalse(evaluator.isDictionaryBased());
  }

  @Test
  public void regexpLikeUsesIFSTEvaluatorWhenIFSTAndDictEncodedForward()
      throws Exception {
    PredicateEvaluator evaluator = runRegexpLikeAndGetEvaluator(
        true, true, false, true, true, false);
    assertTrue(evaluator.isDictionaryBased());
  }

  private PredicateEvaluator runRegexpLikeAndGetEvaluator(boolean caseInsensitive, boolean hasIFST, boolean hasFST,
      boolean hasDictionary, boolean forwardDictEncoded, boolean hasInverted)
      throws Exception {
    String column = "col";
    DataSource dataSource =
        mockStringDataSource(column, hasIFST, hasFST, hasDictionary, forwardDictEncoded, hasInverted);
    RegexpLikePredicate predicate = caseInsensitive
        ? new RegexpLikePredicate(ExpressionContext.forIdentifier(column), "pat", "i")
        : new RegexpLikePredicate(ExpressionContext.forIdentifier(column), "pat");
    FilterContext filterContext = FilterContext.forPredicate(predicate);

    IndexSegment segment = mock(IndexSegment.class);
    SegmentMetadata segmentMetadata = mock(SegmentMetadata.class);
    when(segmentMetadata.getTotalDocs()).thenReturn(1);
    when(segment.getSegmentMetadata()).thenReturn(segmentMetadata);
    when(segment.getDataSource(Mockito.eq(column), Mockito.any())).thenReturn(dataSource);

    QueryContext queryContext = mock(QueryContext.class);
    when(queryContext.getFilter()).thenReturn(filterContext);
    when(queryContext.isIndexUseAllowed(Mockito.any(DataSource.class), Mockito.any(FieldConfig.IndexType.class)))
        .thenReturn(true);

    SegmentContext segmentContext = new SegmentContext(segment);

    FilterPlanNode planNode = new FilterPlanNode(segmentContext, queryContext);
    try {
      planNode.run();
    } catch (Exception ignored) {
    }

    Pair<Predicate, PredicateEvaluator> pair = planNode.getPredicateEvaluators().get(0);
    return pair.getRight();
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static DataSource mockStringDataSource(String column, boolean hasIFST, boolean hasFST,
      boolean hasDictionary, boolean forwardDictEncoded, boolean hasInverted) {
    DataSource dataSource = Mockito.mock(DataSource.class);
    DataSourceMetadata metadata = Mockito.mock(DataSourceMetadata.class);
    when(metadata.getDataType()).thenReturn(DataType.STRING);
    when(metadata.isSorted()).thenReturn(false);
    when(metadata.getFieldSpec()).thenReturn(new DimensionFieldSpec(column, DataType.STRING, true));
    when(dataSource.getDataSourceMetadata()).thenReturn(metadata);
    when(dataSource.getColumnName()).thenReturn(column);

    ForwardIndexReader forwardIndex = Mockito.mock(ForwardIndexReader.class);
    when(forwardIndex.isDictionaryEncoded()).thenReturn(forwardDictEncoded);
    when(forwardIndex.getStoredType()).thenReturn(DataType.STRING);
    when(dataSource.getForwardIndex()).thenReturn(forwardIndex);

    if (hasDictionary) {
      Dictionary dictionary = Mockito.mock(Dictionary.class);
      when(dictionary.length()).thenReturn(0);
      when(dataSource.getDictionary()).thenReturn(dictionary);
    } else {
      when(dataSource.getDictionary()).thenReturn(null);
    }

    InvertedIndexReader invertedReader = hasInverted ? Mockito.mock(InvertedIndexReader.class) : null;
    TextIndexReader ifstReader = hasIFST ? mockTextIndexReader() : null;
    TextIndexReader fstReader = hasFST ? mockTextIndexReader() : null;
    when(dataSource.getInvertedIndex()).thenReturn(invertedReader);
    when(dataSource.getRangeIndex()).thenReturn(null);
    when(dataSource.getIFSTIndex()).thenReturn(ifstReader);
    when(dataSource.getFSTIndex()).thenReturn(fstReader);

    return dataSource;
  }

  private static TextIndexReader mockTextIndexReader() {
    TextIndexReader reader = Mockito.mock(TextIndexReader.class);
    ImmutableRoaringBitmap emptyBitmap = ImmutableRoaringBitmap.bitmapOf();
    when(reader.getDictIds(Mockito.anyString())).thenReturn(emptyBitmap);
    return reader;
  }
}
