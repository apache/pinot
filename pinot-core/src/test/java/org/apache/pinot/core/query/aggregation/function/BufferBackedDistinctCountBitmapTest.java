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
package org.apache.pinot.core.query.aggregation.function;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.ObjIntConsumer;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.common.DataBlockCache;
import org.apache.pinot.core.common.DataFetcher;
import org.apache.pinot.core.operator.docvalsets.ProjectionBlockValSet;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.segment.local.segment.creator.impl.fwd.SingleValueVarByteRawIndexCreator;
import org.apache.pinot.segment.local.segment.index.forward.ForwardIndexReaderFactory;
import org.apache.pinot.segment.local.segment.index.readers.NullValueVectorReaderImpl;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.compression.ChunkCompressionType;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReaderContext;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.trace.InvocationScope;
import org.apache.pinot.spi.trace.Tracer;
import org.apache.pinot.spi.trace.Tracing;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.mockito.MockedStatic;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// Exercises mapped/chunked BYTES through projection and aggregation, including borrowed-buffer invalidation.
@SuppressWarnings({"rawtypes", "unchecked"})
public class BufferBackedDistinctCountBitmapTest {
  @DataProvider
  public Object[][] formats() {
    List<Object[]> cases = new ArrayList<>();
    for (int version : new int[]{2, 3, 4, 6}) {
      for (ChunkCompressionType codec : new ChunkCompressionType[]{ChunkCompressionType.PASS_THROUGH,
          ChunkCompressionType.LZ4, ChunkCompressionType.SNAPPY, ChunkCompressionType.ZSTANDARD}) {
        cases.add(new Object[]{version, codec});
      }
    }
    return cases.toArray(new Object[0][]);
  }

  @Test(dataProvider = "formats")
  public void testBorrowedInputOwnership(int version, ChunkCompressionType codec)
      throws Exception {
    File dir = Files.createTempDirectory("bitmap-buffer").toFile();
    String column = "bitmap";
    RoaringBitmap large = new RoaringBitmap();
    for (int i = 0; i < 20000; i++) {
      large.add(i * 7919);
    }
    RoaringBitmap run = new RoaringBitmap();
    run.add(40000L, 50000L);
    run.runOptimize();
    RoaringBitmap[] bitmaps = {new RoaringBitmap(), RoaringBitmap.bitmapOf(1, 65535, -1), large, null, run,
        RoaringBitmap.bitmapOf(987654321)};
    byte[][] values = new byte[bitmaps.length][];
    for (int i = 0; i < values.length; i++) {
      // Invalid serialized data for a null row: aggregation must skip it before attempting to build a bitmap view.
      values[i] = bitmaps[i] == null ? new byte[]{1} : RoaringBitmapUtils.serialize(bitmaps[i]);
    }
    int maxLength = Arrays.stream(values).mapToInt(v -> v.length).max().orElseThrow();
    try {
      try (SingleValueVarByteRawIndexCreator writer = new SingleValueVarByteRawIndexCreator(dir, codec, column,
          values.length, DataType.BYTES, maxLength, false, version, 1024, 2)) {
        for (byte[] value : values) {
          writer.putBytes(value);
        }
      }
      File file = new File(dir, column + V1Constants.Indexes.RAW_SV_FORWARD_INDEX_FILE_EXTENSION);
      byte[] original = Files.readAllBytes(file.toPath());
      DistinctCountBitmapAggregationFunction function =
          new DistinctCountBitmapAggregationFunction(List.of(ExpressionContext.forIdentifier(column)), true);
      AggregationResultHolder aggregate = function.createAggregationResultHolder();
      GroupByResultHolder sv = function.createGroupByResultHolder(4, 10);
      GroupByResultHolder mv = function.createGroupByResultHolder(4, 10);
      RoaringBitmap expected = new RoaringBitmap();
      RoaringBitmap[] expectedSV = {new RoaringBitmap(), new RoaringBitmap()};
      RoaringBitmap[] expectedMV = {new RoaringBitmap(), new RoaringBitmap()};
      List<RoaringBitmap> published = new ArrayList<>();
      List<RoaringBitmap> snapshots = new ArrayList<>();
      byte[] nullBitmapBytes = RoaringBitmapUtils.serialize(RoaringBitmap.bitmapOf(3));
      try (PinotDataBuffer nullBuffer = PinotDataBuffer.allocateDirect(nullBitmapBytes.length, ByteOrder.BIG_ENDIAN,
          "bitmap-null-test");
          PinotDataBuffer mapped = PinotDataBuffer.mapReadOnlyBigEndianFile(file);
          ForwardIndexReader reader = spy(ForwardIndexReaderFactory.getInstance().createRawIndexReader(mapped,
              DataType.BYTES, true))) {
        nullBuffer.readFrom(0, nullBitmapBytes);
        // Pin the actual reader view, including huge records, repeated reads, reverse reads and empty values.
        try (ForwardIndexReaderContext context = reader.createContext()) {
          int[] docs = {4, 2, 2, 1, 0, 3};
          reader.readBytesValues(docs, 1, docs.length, (value, index) -> {
            ByteBuffer buffer = (ByteBuffer) value;
            assertTrue(buffer.isDirect());
            assertTrue(buffer.isReadOnly());
            byte[] actual = new byte[buffer.remaining()];
            buffer.get(actual);
            assertEquals(actual, values[docs[index]]);
          }, context);
          assertThrows(IllegalStateException.class, () -> reader.readBytesValues(new int[]{2}, 0, 1,
              (value, index) -> {
                throw new IllegalStateException("consumer failed");
              }, context));
          reader.readBytesValues(new int[]{2}, 0, 1, (value, index) ->
              assertEquals(new ImmutableRoaringBitmap((ByteBuffer) value).toRoaringBitmap(), large), context);
        }
        DataSource source = mock(DataSource.class);
        DataSourceMetadata metadata = mock(DataSourceMetadata.class);
        when(source.getDataSourceMetadata()).thenReturn(metadata);
        when(metadata.getDataType()).thenReturn(DataType.BYTES);
        when(metadata.isSingleValue()).thenReturn(true);
        when(metadata.getNumDocs()).thenReturn(values.length);
        when(source.getForwardIndex()).thenReturn(reader);
        when(source.getNullValueVector()).thenReturn(new NullValueVectorReaderImpl(nullBuffer));
        try (DataFetcher disabled = new DataFetcher(Map.of(column, source), Map.of())) {
          assertFalse(disabled.isBytesBufferEnabled());
        }
        try (DataFetcher fetcher = new DataFetcher(Map.of(column, source),
            Map.of(QueryOptionKey.USE_BUFFER_BACKED_DISTINCT_COUNT_BITMAP, "true"))) {
          DataBlockCache cache = new DataBlockCache(fetcher);
          int[][] blocks = {{0, 1, 2, 3, 4}, {5, 4, 3, 2, 2, 1, 0}};
          for (int[] docs : blocks) {
            cache.initNewBlock(docs, docs.length);
            BlockValSet block = new ProjectionBlockValSet(cache, column, source) {
              @Override
              public byte[][] getBytesValuesSV() {
                throw new AssertionError("Borrowed aggregation must not fall back to byte arrays");
              }
            };
            assertTrue(block.isBytesBufferEnabled());
            Map<ExpressionContext, BlockValSet> input = Map.of(ExpressionContext.forIdentifier(column), block);
            int[] groupKeys = Arrays.stream(docs).map(doc -> doc <= 2 ? 0 : 1).toArray();
            int[][] groups = new int[docs.length][];
            Arrays.setAll(groups, i -> docs[i] <= 1 || docs[i] == 5 ? new int[]{0, 1} : new int[]{0});
            clearInvocations(reader);
            function.aggregate(docs.length, aggregate, input);
            verify(reader, times(2)).readBytesValues(any(), anyInt(), anyInt(), any(), any());
            clearInvocations(reader);
            function.aggregateGroupBySV(docs.length, groupKeys, sv, input);
            verify(reader, times(2)).readBytesValues(any(), anyInt(), anyInt(), any(), any());
            clearInvocations(reader);
            function.aggregateGroupByMV(docs.length, groups, mv, input);
            verify(reader, times(2)).readBytesValues(any(), anyInt(), anyInt(), any(), any());
            for (int i = 0; i < docs.length; i++) {
              RoaringBitmap bitmap = bitmaps[docs[i]];
              if (bitmap != null) {
                expected.or(bitmap);
                expectedSV[groupKeys[i]].or(bitmap);
                for (int key : groups[i]) {
                  expectedMV[key].or(bitmap);
                }
              }
            }
            // Keep every published result alive across the next disjoint input and chunk/context reuse.
            for (int i = 0; i < published.size(); i++) {
              assertEquals(published.get(i), snapshots.get(i));
            }
            List<RoaringBitmap> results = List.of(function.extractAggregationResult(aggregate),
                function.extractGroupByResult(sv, 0), function.extractGroupByResult(sv, 1),
                function.extractGroupByResult(mv, 0), function.extractGroupByResult(mv, 1));
            List<RoaringBitmap> expectedResults =
                List.of(expected, expectedSV[0], expectedSV[1], expectedMV[0], expectedMV[1]);
            for (int i = 0; i < results.size(); i++) {
              assertEquals(results.get(i), expectedResults.get(i));
              published.add(results.get(i));
              snapshots.add(results.get(i).clone());
            }
          }
        }
      }
      // Both mapped source and decompression contexts are now closed. Accumulators must own every result container.
      assertEquals(function.extractAggregationResult(aggregate), expected);
      assertEquals(function.extractGroupByResult(sv, 0), expectedSV[0]);
      assertEquals(function.extractGroupByResult(sv, 1), expectedSV[1]);
      assertEquals(function.extractGroupByResult(mv, 0), expected);
      assertEquals(function.extractGroupByResult(mv, 1), expectedMV[1]);
      for (int i = 0; i < published.size(); i++) {
        assertEquals(published.get(i), snapshots.get(i));
      }
      assertEquals(RoaringBitmapUtils.deserialize(
          function.serializeIntermediateResult(function.extractAggregationResult(aggregate)).getBytes()), expected);
      assertEquals(Files.readAllBytes(file.toPath()), original);
    } finally {
      FileUtils.deleteDirectory(dir);
    }
  }

  @Test
  public void testBorrowedRangeTracing() {
    DataBlockCache cache = mock(DataBlockCache.class);
    when(cache.getNumDocs()).thenReturn(5);
    ProjectionBlockValSet block = new ProjectionBlockValSet(cache, "bitmap", mock(DataSource.class));
    Tracer tracer = mock(Tracer.class);
    InvocationScope first = mock(InvocationScope.class);
    InvocationScope last = mock(InvocationScope.class);
    InvocationScope full = mock(InvocationScope.class);
    for (InvocationScope scope : List.of(first, last, full)) {
      when(scope.isEnabled()).thenReturn(true);
    }
    when(tracer.createScope(ProjectionBlockValSet.class)).thenReturn(first, last, full);
    // Static mocking is scoped to this thread; do not replace the globally registered tracer.
    try (MockedStatic<Tracing> tracing = mockStatic(Tracing.class)) {
      tracing.when(Tracing::getTracer).thenReturn(tracer);
      ObjIntConsumer<ByteBuffer> consumer = (buffer, index) -> { };
      block.forEachBytesValueSV(0, 3, consumer);
      block.forEachBytesValueSV(4, 5, consumer);
      block.getBytesValuesSV();
      verify(first).setNumDocsScanned(3);
      verify(last).setNumDocsScanned(1);
      verify(full).setNumDocsScanned(5);
      for (InvocationScope scope : List.of(first, last, full)) {
        verify(scope).setColumnName("bitmap");
        verify(scope).setOutputDataType(DataType.BYTES, true);
        verify(scope).close();
      }
      verify(cache).forEachBytesValueSV("bitmap", 0, 3, consumer);
      verify(cache).forEachBytesValueSV("bitmap", 4, 5, consumer);
    }
  }
}
