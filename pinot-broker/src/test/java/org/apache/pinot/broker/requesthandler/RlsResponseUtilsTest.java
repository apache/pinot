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
package org.apache.pinot.broker.requesthandler;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import javax.annotation.Nullable;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2.StatKey;
import org.apache.pinot.common.response.broker.QueryProcessingException;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.trace.DefaultRequestContext;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


public class RlsResponseUtilsTest {
  private static final long REQUEST_ID = 4242L;
  // What a failed scalar function reports: the values of the row are its arguments.
  private static final String ROW_VALUE = "California";
  private static final String LEAKING_MESSAGE = "Query execution error on: Server_1 Caught exception while invoking "
      + "method: fromDateTime with arguments: [" + ROW_VALUE + ", yyyy]";
  private static final String WITHHELD = ": error details are withheld because row-level security applies to this "
      + "query. An administrator can find them in the broker log under request id 4242.";
  private static final Map<String, String> RLS_OPTIONS =
      Map.of(RlsUtils.buildRlsFilterKey("mytable"), "( tenant = 7 )", "timeoutMs", "1000");
  private static final Map<String, String> PLAIN_OPTIONS = Map.of("timeoutMs", "1000");

  @DataProvider
  public Object[][] withoutRowFilters() {
    return new Object[][]{
        {"no filter option", PLAIN_OPTIONS},
        {"no options", null},
    };
  }

  @Test(dataProvider = "withoutRowFilters")
  public void testRedactErrorMessagesKeepsMessagesWithoutRowFilters(String name,
      @Nullable Map<String, String> options) {
    BrokerResponseNative response = new BrokerResponseNative(QueryErrorCode.QUERY_EXECUTION, LEAKING_MESSAGE);
    QueryProcessingException before = response.getExceptions().get(0);

    RlsResponseUtils.redactErrorMessages(REQUEST_ID, options, response);

    assertSame(response.getExceptions().get(0), before, name);
    assertTrue(before.getMessage().contains(ROW_VALUE), name);
  }

  /// The flag covers a query whose row filters went into the options of an inner query, such as gapfill.
  @DataProvider
  public Object[][] withRowFilters() {
    return new Object[][]{
        {"filter option, flag not set", RLS_OPTIONS, false},
        {"flag set, no filter option", PLAIN_OPTIONS, true},
        {"flag set, no options", null, true},
    };
  }

  @Test(dataProvider = "withRowFilters")
  public void testRedactErrorMessagesReplacesEveryMessageAndKeepsEveryCode(String name,
      @Nullable Map<String, String> options, boolean flag) {
    BrokerResponseNative response = new BrokerResponseNative(QueryErrorCode.QUERY_EXECUTION, LEAKING_MESSAGE);
    response.addException(new QueryProcessingException(QueryErrorCode.EXECUTION_TIMEOUT,
        "Timed out on Server_2 while evaluating fromDateTime(" + ROW_VALUE + ")"));
    response.setRLSFiltersApplied(flag);

    RlsResponseUtils.redactErrorMessages(REQUEST_ID, options, response);

    List<QueryProcessingException> exceptions = response.getExceptions();
    assertEquals(exceptions.size(), 2, name);
    assertEquals(exceptions.get(0).getErrorCode(), QueryErrorCode.QUERY_EXECUTION.getId(), name);
    assertEquals(exceptions.get(0).getMessage(), "QueryExecutionError" + WITHHELD, name);
    assertEquals(exceptions.get(1).getErrorCode(), QueryErrorCode.EXECUTION_TIMEOUT.getId(), name);
    assertEquals(exceptions.get(1).getMessage(), "ExecutionTimeoutError" + WITHHELD, name);
  }

  @Test
  public void testRedactErrorMessagesKeepsAMessageThatIsOnlyTheDefaultMessageOfItsCode() {
    BrokerResponseNative response = new BrokerResponseNative(QueryErrorCode.TABLE_DOES_NOT_EXIST);
    response.addException(new QueryProcessingException(QueryErrorCode.QUERY_EXECUTION, LEAKING_MESSAGE));
    QueryProcessingException defaultOnly = response.getExceptions().get(0);

    RlsResponseUtils.redactErrorMessages(REQUEST_ID, RLS_OPTIONS, response);

    assertSame(response.getExceptions().get(0), defaultOnly);
    assertEquals(defaultOnly.getMessage(), QueryErrorCode.TABLE_DOES_NOT_EXIST.getDefaultMessage());
    assertEquals(response.getExceptions().get(1).getMessage(), "QueryExecutionError" + WITHHELD);
  }

  /// The broker returns these instances to every request that hits their condition, so changing them would change the
  /// answer of every later request.
  @DataProvider
  public Object[][] sharedResponses() {
    return new Object[][]{
        {BrokerResponseNative.TABLE_DOES_NOT_EXIST},
        {BrokerResponseNative.TABLE_IS_DISABLED},
        {BrokerResponseNative.NO_TABLE_RESULT},
        {BrokerResponseNative.EMPTY_RESULT},
        {BrokerResponseNative.BROKER_ONLY_EXPLAIN_PLAN_OUTPUT},
    };
  }

  @Test(dataProvider = "sharedResponses")
  public void testRedactErrorMessagesLeavesTheSharedResponsesUnchanged(BrokerResponseNative shared) {
    List<QueryProcessingException> before = List.copyOf(shared.getExceptions());
    List<String> messagesBefore = before.stream().map(QueryProcessingException::getMessage).toList();

    RlsResponseUtils.redactErrorMessages(REQUEST_ID, RLS_OPTIONS, shared);

    assertEquals(shared.getExceptions(), before);
    for (int i = 0; i < before.size(); i++) {
      assertSame(shared.getExceptions().get(i), before.get(i));
      assertEquals(before.get(i).getMessage(), messagesBefore.get(i));
    }
  }

  /// The broker can hand the same exception instance to many responses, such as the one for an unavailable remote
  /// cluster, so the redaction must replace the list entry and never change the exception it found there.
  @Test
  public void testRedactErrorMessagesReplacesTheEntryWithoutChangingTheException() {
    QueryProcessingException shared =
        new QueryProcessingException(QueryErrorCode.REMOTE_CLUSTER_UNAVAILABLE, "Cluster east is unavailable");
    BrokerResponseNative response = new BrokerResponseNative();
    response.addException(shared);

    RlsResponseUtils.redactErrorMessages(REQUEST_ID, RLS_OPTIONS, response);

    assertNotSame(response.getExceptions().get(0), shared);
    assertEquals(shared.getMessage(), "Cluster east is unavailable");
    assertEquals(response.getExceptions().get(0).getErrorCode(), QueryErrorCode.REMOTE_CLUSTER_UNAVAILABLE.getId());
    assertEquals(response.getExceptions().get(0).getMessage(), "RemoteClusterUnavailable" + WITHHELD);
  }

  /// The multi-stage response has no setter for its error list, so the redaction has to work through the list it
  /// returns.
  @Test
  public void testRedactErrorMessagesMultiStage() {
    BrokerResponseNativeV2 response = new BrokerResponseNativeV2();
    response.addException(new QueryProcessingException(QueryErrorCode.QUERY_EXECUTION, LEAKING_MESSAGE));

    RlsResponseUtils.redactErrorMessages(REQUEST_ID, new HashMap<>(RLS_OPTIONS), response);

    assertEquals(response.getExceptions().size(), 1);
    assertEquals(response.getExceptions().get(0).getMessage(), "QueryExecutionError" + WITHHELD);
  }

  @Test
  public void testRedactErrorMessagesNamesTheNumericCodeWhenTheCodeIsUnknownOrHasNoName() {
    BrokerResponse response = new BrokerResponseNative();
    response.getExceptions().add(new QueryProcessingException(99_999, "unknown code with " + ROW_VALUE));
    // This code has an empty default message.
    response.getExceptions().add(new QueryProcessingException(QueryErrorCode.BROKER_SEGMENT_UNAVAILABLE,
        "segments of tenant " + ROW_VALUE + " unavailable"));

    RlsResponseUtils.redactErrorMessages(REQUEST_ID, RLS_OPTIONS, response);

    assertEquals(response.getExceptions().get(0).getErrorCode(), 99_999);
    assertEquals(response.getExceptions().get(0).getMessage(), "Error 99999" + WITHHELD);
    assertEquals(response.getExceptions().get(1).getErrorCode(), QueryErrorCode.BROKER_SEGMENT_UNAVAILABLE.getId());
    assertEquals(response.getExceptions().get(1).getMessage(), "Error 305" + WITHHELD);
  }

  @Test
  public void testRedactErrorMessagesLeavesAResponseWithoutErrorsAlone() {
    BrokerResponseNative response = new BrokerResponseNative();
    response.setRLSFiltersApplied(true);

    RlsResponseUtils.redactErrorMessages(REQUEST_ID, RLS_OPTIONS, response);

    assertTrue(response.getExceptions().isEmpty());
    assertTrue(response.getRLSFiltersApplied());
  }

  /// A logical table carries its row filters under keys of its own, which count as well.
  @Test
  public void testHasRowFilters() {
    assertTrue(RlsResponseUtils.hasRowFilters(RLS_OPTIONS));
    assertTrue(RlsResponseUtils.hasRowFilters(Map.of(RlsUtils.LOGICAL_TABLE_RLS_FILTER_KEY, "( tenant = 7 )")));
    assertFalse(RlsResponseUtils.hasRowFilters(PLAIN_OPTIONS));
    assertFalse(RlsResponseUtils.hasRowFilters(Map.of()));
    assertFalse(RlsResponseUtils.hasRowFilters(null));
  }

  /// The REST resource answers an exception that leaves the request handler with its message, so a row value in it
  /// would reach the client the way one in a response does. The code is the one the exception carries, if any.
  @DataProvider
  public Object[][] thrown() {
    return new Object[][]{
        {new IllegalStateException(LEAKING_MESSAGE), QueryErrorCode.INTERNAL, "InternalError"},
        {new TimeoutException("Timed out on the row of " + ROW_VALUE), QueryErrorCode.INTERNAL, "InternalError"},
        {new QueryException(QueryErrorCode.BROKER_TIMEOUT, "Timed out on the row of " + ROW_VALUE),
            QueryErrorCode.BROKER_TIMEOUT, "BrokerTimeoutError"},
        {new BadQueryRequestException("Cannot use the value " + ROW_VALUE), QueryErrorCode.QUERY_VALIDATION,
            "QueryValidationError"},
    };
  }

  @Test(dataProvider = "thrown")
  public void testGetRedactedErrorResponseKeepsTheCodeAndNoDetails(Exception thrown, QueryErrorCode code,
      String codeName) {
    RequestContext requestContext = new DefaultRequestContext();

    BrokerResponse response = RlsResponseUtils.getRedactedErrorResponse(REQUEST_ID, requestContext, thrown);

    assertEquals(response.getExceptions().size(), 1);
    assertEquals(response.getExceptions().get(0).getErrorCode(), code.getId());
    assertEquals(response.getExceptions().get(0).getMessage(), codeName + WITHHELD);
    assertEquals(requestContext.getErrorCode(), code.getId());
    // The handler sets the flag on the response it returns for such a query, and the query log copies it.
    assertTrue(response.getRLSFiltersApplied());
  }

  /// The multi-stage broker hides the stats that show the layout of the whole table.
  @Test
  public void testHideTableLayoutStatsMultiStage() {
    BrokerResponseNativeV2 response = new BrokerResponseNativeV2();
    StatMap<StatKey> stats = new StatMap<>(StatKey.class)
        .merge(StatKey.TOTAL_DOCS, 1000L)
        .merge(StatKey.NUM_SEGMENTS_QUERIED, 10)
        .merge(StatKey.NUM_SEGMENTS_PROCESSED, 8)
        .merge(StatKey.NUM_SEGMENTS_MATCHED, 5)
        .merge(StatKey.NUM_CONSUMING_SEGMENTS_QUERIED, 2)
        .merge(StatKey.NUM_SEGMENTS_PRUNED_BY_BROKER, 3)
        .merge(StatKey.NUM_SEGMENTS_PRUNED_BY_SERVER, 2)
        .merge(StatKey.NUM_DOCS_SCANNED, 42L);
    response.addBrokerStats(stats);

    RlsResponseUtils.hideTableLayoutStats(response);

    assertEquals(response.getTotalDocs(), 0L);
    assertEquals(response.getNumSegmentsQueried(), 0L);
    assertEquals(response.getNumSegmentsProcessed(), 0L);
    assertEquals(response.getNumSegmentsMatched(), 0L);
    assertEquals(response.getNumConsumingSegmentsQueried(), 0L);
    assertEquals(response.getNumSegmentsPrunedByBroker(), 0L);
    assertEquals(response.getNumSegmentsPrunedByServer(), 0L);
    // numDocsScanned only counts the rows of the tenant, so it stays
    assertEquals(response.getNumDocsScanned(), 42L);
  }
}
