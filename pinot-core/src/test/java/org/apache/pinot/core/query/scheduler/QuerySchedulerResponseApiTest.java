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
package org.apache.pinot.core.query.scheduler;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.LongAccumulator;
import org.apache.pinot.common.datatable.DataTable;
import org.apache.pinot.common.datatable.DataTable.MetadataKey;
import org.apache.pinot.common.datatable.DataTableFactory;
import org.apache.pinot.common.datatable.DataTableSizeLimitException;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.common.datatable.DataTableBuilderV4;
import org.apache.pinot.core.operator.blocks.InstanceResponseBlock;
import org.apache.pinot.core.operator.blocks.results.BaseResultsBlock;
import org.apache.pinot.core.query.executor.QueryExecutor;
import org.apache.pinot.core.query.request.ServerQueryRequest;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.scheduler.resources.UnboundedResourceManager;
import org.apache.pinot.segment.spi.memory.CompoundDataBuffer;
import org.apache.pinot.segment.spi.memory.DataBuffer;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.Query.Request.MetadataKeys;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests response limits and the bridge between the deprecated `byte[]` API of [QueryScheduler] and its
/// [DataBuffer] API in both directions.
public class QuerySchedulerResponseApiTest {
  private static final byte[] RESPONSE_BYTES = {1, 2, 3, 4, 5, 6, 7};
  private static final PinotConfiguration CONFIG = new PinotConfiguration();

  /// A scheduler written against the old API, like the ones outside this repository.
  @Test
  public void testSubmitResponseWrapsDeprecatedSubmit()
      throws Exception {
    QueryScheduler scheduler = new TestScheduler() {
      @Override
      @SuppressWarnings("deprecation")
      public ListenableFuture<byte[]> submit(ServerQueryRequest queryRequest) {
        return Futures.immediateFuture(RESPONSE_BYTES);
      }
    };
    DataBuffer response = scheduler.submitResponse(mock(ServerQueryRequest.class)).get();
    byte[] bytes = new byte[Math.toIntExact(response.size())];
    response.copyTo(0, bytes);
    assertEquals(bytes, RESPONSE_BYTES);
  }

  /// A scheduler written against the new API, called through the deprecated method.
  @Test
  @SuppressWarnings("deprecation")
  public void testDeprecatedSubmitCopiesSubmitResponse()
      throws Exception {
    QueryScheduler scheduler = new TestScheduler() {
      @Override
      public ListenableFuture<DataBuffer> submitResponse(ServerQueryRequest queryRequest) {
        // Split the response into three buffers.
        CompoundDataBuffer.Builder builder = new CompoundDataBuffer.Builder();
        builder.addBuffer(ByteBuffer.wrap(RESPONSE_BYTES, 0, 2).slice());
        builder.addBuffer(ByteBuffer.wrap(RESPONSE_BYTES, 2, 3).slice());
        builder.addBuffer(ByteBuffer.wrap(RESPONSE_BYTES, 5, 2).slice());
        return Futures.immediateFuture(builder.build());
      }
    };
    assertEquals(scheduler.submit(mock(ServerQueryRequest.class)).get(), RESPONSE_BYTES);
  }

  @Test
  public void testSchedulerMustOverrideOneSubmitMethod() {
    assertThrows(IllegalStateException.class, TestScheduler::new);
  }

  @Test
  public void testResponseBudget()
      throws Exception {
    DataTableBuilderV4 builder = new DataTableBuilderV4(
        new DataSchema(new String[]{"value"}, new ColumnDataType[]{ColumnDataType.STRING}));
    for (int i = 0; i < 32; i++) {
      builder.startRow();
      builder.setColumn(0, i + "東京".repeat(16));
      builder.finishRow();
    }
    DataTable table = builder.build();
    BaseResultsBlock results = mock(BaseResultsBlock.class);
    when(results.getDataTable()).thenReturn(table);
    TestScheduler scheduler = directScheduler();
    try {
      InstanceResponseBlock block = new InstanceResponseBlock(results);
      when(scheduler._queryExecutor.execute(any(), any())).thenReturn(block);
      long size = scheduler.submitResponse(request(Map.of())).get().size();
      DataTable exact = decode(scheduler.submitResponse(request(
          Map.of(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES, Long.toString(size)))).get());
      assertTrue(exact.getExceptions().isEmpty());
      assertEquals(exact.getNumberOfRows(), 32);
      for (int i = 0; i < 32; i++) {
        assertEquals(exact.getString(i, 0), table.getString(i, 0));
      }

      DataBuffer response = scheduler.submitResponse(request(
          Map.of(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES, "1024"))).get();
      assertTrue(response.size() < 1024);
      DataTable error = decode(response);
      assertEquals(error.getNumberOfRows(), 0);
      assertEquals(error.getMetadata().get(MetadataKey.REQUEST_ID.getName()), "2804");
      assertEquals(error.getMetadata().get(MetadataKey.QUERY_ID.getName()), "2804_O");
      assertEquals(error.getMetadata().get(MetadataKey.WORKLOAD_NAME.getName()), "default");
      String message = error.getExceptions().get(QueryErrorCode.QUERY_CANCELLATION.getId());
      assertTrue(message.contains("stage=stringDictionary"));
      assertTrue(message.contains("bytes=" + size));
      assertTrue(message.contains("limit=1024"));
      assertTrue(message.contains("requestId=2804"));

      DataBuffer largeMetadata = scheduler.submitResponse(request(
          Map.of(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES, "1024", QueryOptionKey.WORKLOAD_NAME,
              "x".repeat(4096)))).get();
      assertTrue(largeMetadata.size() < 1024);
      assertEquals(decode(largeMetadata).getMetadata().get(MetadataKey.REQUEST_ID.getName()), "2804");

      // A limit smaller than the error header must still produce one decodable, request-correlated error.
      DataTable tiny = decode(scheduler.submitResponse(request(
          Map.of(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES, "1"))).get());
      assertEquals(tiny.getNumberOfRows(), 0);
      assertEquals(tiny.getMetadata().get(MetadataKey.REQUEST_ID.getName()), "2804");
      assertTrue(tiny.getExceptions().get(QueryErrorCode.QUERY_CANCELLATION.getId()).contains("limit=1,"));

      // A concurrent explicit termination must retain its reason even for an oversized dictionary.
      when(scheduler._queryExecutor.execute(any(), any())).thenAnswer(invocation -> {
        QueryThreadContext.get().getExecutionContext().terminate(QueryErrorCode.QUERY_CANCELLATION, "cancelled");
        return block;
      });
      DataTable cancelled = decode(scheduler.submitResponse(request(
          Map.of(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES, "1024"))).get());
      assertEquals(cancelled.getExceptions().get(QueryErrorCode.QUERY_CANCELLATION.getId()), "cancelled");
    } finally {
      scheduler.getResourceManager().stop();
    }
  }

  @Test
  public void testBudgetForDataTableImplementingOnlyToBytes()
      throws Exception {
    DataTable legacy = mock(DataTable.class, CALLS_REAL_METHODS);
    when(legacy.toBytes()).thenReturn(RESPONSE_BYTES);
    DataBuffer exact = legacy.toDataBuffer(RESPONSE_BYTES.length);
    byte[] bytes = new byte[Math.toIntExact(exact.size())];
    exact.copyTo(0, bytes);
    assertEquals(bytes, RESPONSE_BYTES);

    DataTableSizeLimitException rejected =
        expectThrows(DataTableSizeLimitException.class, () -> legacy.toDataBuffer(RESPONSE_BYTES.length - 1));
    assertEquals(rejected.getSizeBytes(), RESPONSE_BYTES.length);
    assertTrue(rejected.getMessage().contains("stage=response"));
  }

  @Test
  public void testFinalBudgetCheckOnSerializationError()
      throws Exception {
    // The fallback error is built after the original serializer fails. It must still obey the final size check.
    BaseResultsBlock results = mock(BaseResultsBlock.class);
    String detail = "x".repeat(256);
    when(results.getDataTable()).thenThrow(QueryErrorCode.QUERY_EXECUTION.asException(detail));
    TestScheduler scheduler = directScheduler();
    try {
      InstanceResponseBlock block = new InstanceResponseBlock(results);
      when(scheduler._queryExecutor.execute(any(), any())).thenReturn(block);
      DataBuffer original = scheduler.submitResponse(request(Map.of())).get();
      assertEquals(decode(original).getExceptions().get(QueryErrorCode.QUERY_EXECUTION.getId()), detail);
      long limit = original.size() - 1;
      DataBuffer bounded = scheduler.submitResponse(request(
          Map.of(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES, Long.toString(limit)))).get();
      assertTrue(bounded.size() <= limit);
      DataTable error = decode(bounded);
      assertEquals(error.getNumberOfRows(), 0);
      assertEquals(error.getMetadata().get(MetadataKey.REQUEST_ID.getName()), "2804");
      String message = error.getExceptions().get(QueryErrorCode.QUERY_CANCELLATION.getId());
      assertTrue(message.contains("stage=response, bytes=" + original.size() + ", limit=" + limit));
    } finally {
      scheduler.getResourceManager().stop();
    }
  }

  private static TestScheduler directScheduler() {
    return new TestScheduler() {
      @Override
      public ListenableFuture<DataBuffer> submitResponse(ServerQueryRequest request) {
        try (var executor = MoreExecutors.newDirectExecutorService()) {
          return Futures.immediateFuture(processQueryAndSerializeResponse(request, executor));
        }
      }
    };
  }

  private static ServerQueryRequest request(Map<String, String> options) {
    QueryContext context = new QueryContext.Builder().setTableName("hits_OFFLINE").setSelectExpressions(List.of())
        .setQueryOptions(options).build();
    return new ServerQueryRequest(context, List.of(), Map.of(MetadataKeys.REQUEST_ID, "2804"), ServerMetrics.get());
  }

  private static DataTable decode(DataBuffer response)
      throws Exception {
    byte[] bytes = new byte[Math.toIntExact(response.size())];
    response.copyTo(0, bytes);
    return DataTableFactory.getDataTable(bytes);
  }

  /// Overrides neither submit method, so subclasses choose which one to override.
  private static class TestScheduler extends QueryScheduler {
    TestScheduler() {
      super(CONFIG, "serverId", mock(QueryExecutor.class), ThreadAccountantUtils.getNoOpAccountant(),
          new LongAccumulator(Long::max, 0), new UnboundedResourceManager(CONFIG));
    }

    @Override
    public String name() {
      return "test";
    }
  }
}
