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
package org.apache.pinot.core.query.request;

import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.common.metrics.ServerMetrics;
import org.apache.pinot.common.proto.Server.ServerRequest;
import org.apache.pinot.common.request.InstanceRequest;
import org.apache.pinot.common.request.TableSegmentsInfo;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.RequestContextUtils;
import org.apache.pinot.common.utils.grpc.ServerGrpcRequestBuilder;
import org.apache.pinot.core.operator.transform.function.GroovyTransformFunction;
import org.apache.pinot.core.operator.transform.function.TransformFunctionFactory;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.sql.parsers.CalciteSqlCompiler;
import org.testng.annotations.Test;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests server request decoding, including segment selection and the policy applied to query transforms.
public class ServerQueryRequestTest {

  private static final String GROOVY_EXPRESSION =
      "groovy('{\"returnType\":\"INT\",\"isSingleValue\":true}', '1 + 2')";

  @Test
  public void shouldRestrictGroovyForBothGrpcPayloadTypes()
      throws Exception {
    String sql = "SELECT 1 FROM (SELECT 1 FROM tbl_OFFLINE) AS nestedTable";
    ServerGrpcRequestBuilder builder = new ServerGrpcRequestBuilder().setSegments(List.of("segment1"))
        .setBrokerId("broker");
    ServerRequest sqlRequest = builder.setSql(sql).build();
    ServerRequest serializedRequest = builder.setBrokerRequest(CalciteSqlCompiler.compileToBrokerRequest(sql)).build();
    ExpressionContext script = RequestContextUtils.getExpression(GROOVY_EXPRESSION);
    ExpressionContext array = RequestContextUtils.getExpression("arrayValueConstructor(1, 2)");
    for (ServerRequest request : List.of(sqlRequest, serializedRequest)) {
      QueryContext context = new ServerQueryRequest(request, ServerMetrics.get()).getQueryContext();
      for (QueryContext query : List.of(context, context.getSubquery())) {
        BadQueryRequestException error = expectThrows(BadQueryRequestException.class,
            () -> TransformFunctionFactory.get(script, Map.of(), query));
        assertTrue(error.getMessage().contains("Groovy is disabled for server gRPC queries"), error.getMessage());
        assertFalse(TransformFunctionFactory.get(array, Map.of(), query).getResultMetadata().isSingleValue());
      }
    }
  }

  @Test
  public void shouldPreserveGroovyForNettyInstanceRequests() {
    QueryContext context = request(List.of("segment1"), null).getQueryContext();
    ExpressionContext script = RequestContextUtils.getExpression(GROOVY_EXPRESSION);
    assertTrue(TransformFunctionFactory.get(script, Map.of(), context) instanceof GroovyTransformFunction);
  }

  @Test
  public void shouldHaveSegmentsWhenTheFlatListIsPopulated() {
    assertTrue(request(List.of("segment1"), null).hasSegmentsToQuery());
  }

  @Test
  public void shouldNotHaveSegmentsWhenTheFlatListIsEmpty() {
    assertFalse(request(List.of(), null).hasSegmentsToQuery());
  }

  @Test
  public void shouldHaveSegmentsWhenOnlyTheOptionalListIsPopulated() {
    assertTrue(request(List.of(), List.of("segment1"), null).hasSegmentsToQuery());
  }

  /// A logical table sets the per-table lists instead and leaves the flat one unset, which Thrift reports as null.
  /// Reading it without checking would throw, so this pins both that it stays null and that the question is still
  /// answered from the other representation.
  @Test
  public void shouldHaveSegmentsWhenOnlyThePerTableListsArePopulated() {
    ServerQueryRequest request =
        request(null, List.of(new TableSegmentsInfo("tbl_OFFLINE", List.of("segment1"))));

    assertNull(request.getSegmentsToQuery(), "expected the flat list to be null on the logical table path");
    assertTrue(request.hasSegmentsToQuery());
  }

  @Test
  public void shouldNotHaveSegmentsWhenThePerTableListsAreAllEmpty() {
    ServerQueryRequest request = request(null,
        List.of(new TableSegmentsInfo("tbl1_OFFLINE", List.of()), new TableSegmentsInfo("tbl2_OFFLINE", List.of())));

    assertFalse(request.hasSegmentsToQuery());
  }

  @Test
  public void shouldHaveSegmentsWhenOnlyOneOfThePerTableListsIsPopulated() {
    assertTrue(request(null,
        List.of(new TableSegmentsInfo("tbl1_OFFLINE", List.of()),
            new TableSegmentsInfo("tbl2_OFFLINE", List.of("segment1")))).hasSegmentsToQuery());
  }

  @Test
  public void shouldHaveSegmentsWhenOnlyAPerTableOptionalListIsPopulated() {
    TableSegmentsInfo tableSegmentsInfo = new TableSegmentsInfo("tbl_OFFLINE", List.of());
    tableSegmentsInfo.setOptionalSegments(List.of("segment1"));

    assertTrue(request(null, List.of(tableSegmentsInfo)).hasSegmentsToQuery());
  }

  /// Exactly one of the two arguments is set on a real request, mirroring
  /// `ServerPlanRequestUtils.compileInstanceRequest`.
  private static ServerQueryRequest request(@Nullable List<String> searchSegments,
      @Nullable List<TableSegmentsInfo> tableSegmentsInfoList) {
    return request(searchSegments, null, tableSegmentsInfoList);
  }

  /// Same as [#request(List, List)], with the optional segments that go along with the flat list.
  private static ServerQueryRequest request(@Nullable List<String> searchSegments,
      @Nullable List<String> optionalSegments, @Nullable List<TableSegmentsInfo> tableSegmentsInfoList) {
    InstanceRequest instanceRequest = new InstanceRequest();
    instanceRequest.setRequestId(1);
    instanceRequest.setBrokerId("broker");
    instanceRequest.setQuery(CalciteSqlCompiler.compileToBrokerRequest("SELECT * FROM tbl"));
    if (searchSegments != null) {
      instanceRequest.setSearchSegments(searchSegments);
    }
    if (optionalSegments != null) {
      instanceRequest.setOptionalSegments(optionalSegments);
    }
    if (tableSegmentsInfoList != null) {
      instanceRequest.setTableSegmentsInfoList(tableSegmentsInfoList);
    }
    return new ServerQueryRequest(instanceRequest, ServerMetrics.get(), System.currentTimeMillis());
  }
}
