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

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Executor;
import javax.annotation.Nullable;
import javax.ws.rs.core.HttpHeaders;
import org.apache.calcite.sql.SqlDelete;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.pinot.broker.grpc.GrpcRequesterIdentity;
import org.apache.pinot.common.cursors.AbstractResponseStore;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.CursorResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.spi.auth.broker.RequesterIdentity;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.trace.CursorDependencyTracker;
import org.apache.pinot.spi.trace.RequestContext;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.tsdb.spi.series.TimeSeriesBlock;


/// `BrokerRequestHandlerDelegate` delegates the inbound broker request to one of the enabled
/// [BrokerRequestHandler] based on the requested handle type.
///
/// {@see: @CommonConstant
public class BrokerRequestHandlerDelegate implements BrokerRequestHandler {
  private final BaseSingleStageBrokerRequestHandler _singleStageBrokerRequestHandler;
  private final MultiStageBrokerRequestHandler _multiStageBrokerRequestHandler;
  private final TimeSeriesRequestHandler _timeSeriesRequestHandler;
  private final AbstractResponseStore _responseStore;

  public BrokerRequestHandlerDelegate(BaseSingleStageBrokerRequestHandler singleStageBrokerRequestHandler,
      @Nullable MultiStageBrokerRequestHandler multiStageBrokerRequestHandler,
      @Nullable TimeSeriesRequestHandler timeSeriesRequestHandler, AbstractResponseStore responseStore) {
    _singleStageBrokerRequestHandler = singleStageBrokerRequestHandler;
    _multiStageBrokerRequestHandler = multiStageBrokerRequestHandler;
    _timeSeriesRequestHandler = timeSeriesRequestHandler;
    _responseStore = responseStore;
  }

  @Nullable
  public MultiStageBrokerRequestHandler getMultiStageBrokerRequestHandler() {
    return _multiStageBrokerRequestHandler;
  }

  @Override
  public void start() {
    _singleStageBrokerRequestHandler.start();
    if (_multiStageBrokerRequestHandler != null) {
      _multiStageBrokerRequestHandler.start();
    }
    if (_timeSeriesRequestHandler != null) {
      _timeSeriesRequestHandler.start();
    }
  }

  @Override
  public int preConnectServers(long deadlineMs) {
    // Only the single-stage handler owns the broker-to-server Netty channels; the multi-stage (gRPC)
    // and time-series paths have nothing to pre-connect here.
    return _singleStageBrokerRequestHandler.preConnectServers(deadlineMs);
  }

  @Override
  public void shutDown() {
    _singleStageBrokerRequestHandler.shutDown();
    if (_multiStageBrokerRequestHandler != null) {
      _multiStageBrokerRequestHandler.shutDown();
    }
    if (_timeSeriesRequestHandler != null) {
      _timeSeriesRequestHandler.shutDown();
    }
  }

  /// Warms only the single-stage handler. It owns the broker-to-server netty channels, which is the data
  /// plane that starts empty on a fresh broker; the multi-stage handler already warms its own compile path
  /// in `start()`, and the time-series handler shares the single-stage transport.
  @Override
  public boolean warmUp(BrokerWarmupConfig config, long deadlineMs) {
    return _singleStageBrokerRequestHandler.warmUp(config, deadlineMs);
  }

  @Override
  public BrokerResponse handleRequest(JsonNode request, @Nullable SqlNodeAndOptions sqlNodeAndOptions,
      @Nullable RequesterIdentity requesterIdentity, RequestContext requestContext, @Nullable HttpHeaders httpHeaders)
      throws Exception {
    // Pinot installations may either use PinotClientRequest or this class in order to process a query that
    // arrives via their custom container. The custom code may add its own overhead in either pre-processing
    // or post-processing stages, and should be measured independently.
    // In order to accommodate for both code paths, we set the request arrival time only if it is not already set.
    if (requestContext.getRequestArrivalTimeMillis() <= 0) {
      requestContext.setRequestArrivalTimeMillis(System.currentTimeMillis());
    }
    // Parse the query if needed
    if (sqlNodeAndOptions == null) {
      try {
        sqlNodeAndOptions = RequestUtils.parseQuery(request.get(Request.SQL).asText(), request);
      } catch (Exception e) {
        // Do not log or emit metric here because it is pure user error
        QueryErrorCode errorCode = QueryErrorCode.fromThrowable(e, QueryErrorCode.SQL_PARSING);
        requestContext.setErrorCode(errorCode);
        return new BrokerResponseNative(errorCode, e.getMessage());
      }
    }

    // gRPC and custom containers can call this handler directly, bypassing the REST DELETE authorization path.
    if (sqlNodeAndOptions.getSqlNode() instanceof SqlDelete) {
      requestContext.setErrorCode(QueryErrorCode.SQL_PARSING);
      return new BrokerResponseNative(QueryErrorCode.SQL_PARSING,
          "DELETE is only supported by the broker SQL endpoint.");
    }

    BaseBrokerRequestHandler requestHandler = _singleStageBrokerRequestHandler;
    if (QueryOptionsUtils.isUseMultistageEngine(sqlNodeAndOptions.getOptions())) {
      if (GrpcRequesterIdentity.isMaterializedViewRefresh(requesterIdentity)
          && GrpcRequesterIdentity.getMaterializedViewRefreshTableName(requesterIdentity) == null) {
        requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
        return new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION,
            "Multi-stage materialized-view refresh requires a named destination");
      }
      if (_multiStageBrokerRequestHandler != null) {
        requestHandler = _multiStageBrokerRequestHandler;
      } else {
        return new BrokerResponseNative(QueryErrorCode.INTERNAL, "V2 Multi-Stage query engine not enabled.");
      }
    }

    boolean getCursor = QueryOptionsUtils.isGetCursor(sqlNodeAndOptions.getOptions());
    try (CursorDependencyTracker tracker = getCursor && (requestContext.getAuthorizedLookupTables() == null
        || requestContext.getCursorSubqueryTables() == null || requestContext.getAuthorizedQueryTables() == null)
        ? CursorDependencyTracker.open(requestContext) : null) {
      BrokerResponse response = requestHandler.handleRequest(request, sqlNodeAndOptions, requesterIdentity,
          requestContext, httpHeaders);
      if (getCursor && response.getExceptionsSize() == 0) {
        return getCursorResponse(QueryOptionsUtils.getCursorNumRows(sqlNodeAndOptions.getOptions()), response,
            requestContext, requestHandler, requesterIdentity, httpHeaders);
      }
      return response;
    }
  }

  @Override
  public TimeSeriesBlock handleTimeSeriesRequest(String lang, String rawQueryParamString,
      Map<String, String> queryParams, RequestContext requestContext, RequesterIdentity requesterIdentity,
      HttpHeaders httpHeaders) throws QueryException {
    if (_timeSeriesRequestHandler != null) {
      return _timeSeriesRequestHandler.handleTimeSeriesRequest(lang, rawQueryParamString, queryParams, requestContext,
          requesterIdentity, httpHeaders);
    }
    throw new QueryException(QueryErrorCode.INTERNAL, "Time series query engine not enabled.");
  }

  @Override
  public BrokerResponse handleExplainTimeSeriesRequest(String lang, String rawQueryParamString,
      Map<String, String> queryParams, RequesterIdentity requesterIdentity, HttpHeaders httpHeaders) {
    if (_timeSeriesRequestHandler != null) {
      return _timeSeriesRequestHandler.handleExplainTimeSeriesRequest(lang, rawQueryParamString, queryParams,
          requesterIdentity, httpHeaders);
    }
    throw new QueryException(QueryErrorCode.INTERNAL, "Time series query engine not enabled.");
  }

  @Override
  public Map<Long, String> getRunningQueries() {
    // Both engines share the same request ID generator, so the query will have unique IDs across the two engines.
    Map<Long, String> queries = new HashMap<>(_singleStageBrokerRequestHandler.getRunningQueries());
    if (_multiStageBrokerRequestHandler != null) {
      queries.putAll(_multiStageBrokerRequestHandler.getRunningQueries());
    }
    return queries;
  }

  @Override
  public boolean cancelQuery(long queryId, int timeoutMs, Executor executor, HttpClientConnectionManager connMgr,
      Map<String, Integer> serverResponses)
      throws Exception {
    if (_multiStageBrokerRequestHandler != null && _multiStageBrokerRequestHandler.cancelQuery(
        queryId, timeoutMs, executor, connMgr, serverResponses)) {
      return true;
    }
    return _singleStageBrokerRequestHandler.cancelQuery(queryId, timeoutMs, executor, connMgr, serverResponses);
  }

  @Override
  public boolean cancelQueryByClientId(String clientQueryId, int timeoutMs, Executor executor,
      HttpClientConnectionManager connMgr, Map<String, Integer> serverResponses)
      throws Exception {
    if (_multiStageBrokerRequestHandler != null && _multiStageBrokerRequestHandler.cancelQueryByClientId(
        clientQueryId, timeoutMs, executor, connMgr, serverResponses)) {
      return true;
    }
    return _singleStageBrokerRequestHandler.cancelQueryByClientId(
        clientQueryId, timeoutMs, executor, connMgr, serverResponses);
  }

  @Override
  public OptionalLong getRequestIdByClientId(String clientQueryId) {
    if (_multiStageBrokerRequestHandler != null) {
      OptionalLong mseReqId = _multiStageBrokerRequestHandler.getRequestIdByClientId(clientQueryId);
      if (mseReqId.isPresent()) {
        return mseReqId;
      }
    }
    return _singleStageBrokerRequestHandler.getRequestIdByClientId(clientQueryId);
  }

  private BrokerResponse getCursorResponse(Integer numRows, BrokerResponse response, RequestContext requestContext,
      BaseBrokerRequestHandler requestHandler, @Nullable RequesterIdentity requester, @Nullable HttpHeaders headers)
      throws Exception {
    if (numRows == null) {
      throw new RuntimeException(
          "numRows not specified when requesting a cursor for request id: " + response.getRequestId());
    }
    Set<String> authorizedLookupTables = requestContext.getAuthorizedLookupTables();
    Set<String> subqueryTables = requestContext.getCursorSubqueryTables();
    if (authorizedLookupTables == null || subqueryTables == null) {
      throw QueryErrorCode.QUERY_VALIDATION.asException("Cursor authorization scope is unavailable");
    }
    Set<String> queryTables;
    if (requestHandler == _multiStageBrokerRequestHandler) {
      // The multi-stage response already uses the authorized plan names.
      queryTables = new HashSet<>(response.getTablesQueried());
      queryTables.addAll(subqueryTables);
    } else {
      queryTables = requestContext.getAuthorizedQueryTables();
      if (queryTables == null || (queryTables.isEmpty() && !response.getTablesQueried().isEmpty())) {
        throw QueryErrorCode.QUERY_VALIDATION.asException("Cursor authorization scope is unavailable");
      }
    }
    if (response.getRLSFiltersApplied() || !requestHandler.canStoreCursor(requester, headers, queryTables)) {
      requestContext.setErrorCode(QueryErrorCode.QUERY_VALIDATION);
      return new BrokerResponseNative(QueryErrorCode.QUERY_VALIDATION,
          "Cursor pagination is unavailable for this query. Run a regular query without a cursor.");
    }
    long cursorStoreStartTimeMs = System.currentTimeMillis();
    _responseStore.storeResponse(response, authorizedLookupTables, subqueryTables, queryTables);
    long cursorStoreTimeMs = System.currentTimeMillis() - cursorStoreStartTimeMs;
    CursorResponse cursorResponse = _responseStore.handleCursorRequest(response.getRequestId(), 0, numRows);
    cursorResponse.setCursorResultWriteTimeMs(cursorStoreTimeMs);
    return cursorResponse;
  }
}
