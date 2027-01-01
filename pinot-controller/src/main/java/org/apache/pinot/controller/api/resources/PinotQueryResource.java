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
package org.apache.pinot.controller.api.resources;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import io.swagger.annotations.ApiOperation;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.ws.rs.Consumes;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.Produces;
import javax.ws.rs.QueryParam;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import org.apache.calcite.sql.SqlDelete;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.io.IOUtils;
import org.apache.hc.core5.net.URIBuilder;
import org.apache.helix.model.InstanceConfig;
import org.apache.pinot.common.Utils;
import org.apache.pinot.common.config.provider.StaticTableCache;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.ProcessingException;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.utils.DatabaseUtils;
import org.apache.pinot.common.utils.LoggerUtils;
import org.apache.pinot.common.utils.config.TagNameUtils;
import org.apache.pinot.common.utils.request.QueryFingerprintUtils;
import org.apache.pinot.common.utils.request.RequestUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.access.AccessControl;
import org.apache.pinot.controller.api.access.AccessControlFactory;
import org.apache.pinot.controller.api.access.AccessType;
import org.apache.pinot.controller.api.access.Authenticate;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.core.auth.Actions;
import org.apache.pinot.core.auth.Authorize;
import org.apache.pinot.core.auth.ManualAuthorization;
import org.apache.pinot.core.auth.TargetType;
import org.apache.pinot.core.query.executor.sql.SqlQueryExecutor;
import org.apache.pinot.query.QueryEnvironment;
import org.apache.pinot.query.parser.utils.ParserUtils;
import org.apache.pinot.query.validate.GroupByAliasShadowedByColumnException;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.LogicalTableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.exception.DatabaseConflictException;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.trace.QueryFingerprint;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.PinotSqlType;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.sql.parsers.dml.DataManipulationStatementParser;
import org.apache.pinot.sql.parsers.dml.DeleteStatement;
import org.apache.pinot.sql.parsers.parser.TableNameExtractor;
import org.apache.pinot.tsdb.planner.TimeSeriesQueryEnvironment;
import org.apache.pinot.tsdb.planner.TimeSeriesTableMetadataProvider;
import org.apache.pinot.tsdb.spi.RangeTimeSeriesRequest;
import org.apache.pinot.tsdb.spi.TimeSeriesLogicalPlanResult;
import org.apache.pinot.tsdb.spi.TimeSeriesLogicalPlanner;
import org.glassfish.grizzly.http.server.Request;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


@Path("/")
public class PinotQueryResource {
  private static final Logger LOGGER = LoggerFactory.getLogger(PinotQueryResource.class);
  private static final String SQL_ENDPOINT = "/sql";
  private static final String TIME_SERIES_RANGE_ENDPOINT = "/timeseries/api/v1/query_range";
  private static final String TIME_SERIES_POST_ENDPOINT = "/query/timeseries";
  /// Logged in place of the fingerprint of a `DELETE` that cannot be fingerprinted, see [#deleteLogMessage]
  private static final String REDACTED = "REDACTED";

  @Inject
  SqlQueryExecutor _sqlQueryExecutor;

  @Inject
  PinotHelixResourceManager _pinotHelixResourceManager;

  @Inject
  AccessControlFactory _accessControlFactory;

  @Inject
  ControllerConf _controllerConf;

  @POST
  @Path("sql")
  // Queries and DELETE are authorized by this resource (queries also by the broker), INSERT INTO ... FROM FILE by the
  // task API that it calls with the request headers
  @ManualAuthorization
  public StreamingOutput handlePostSql(String requestJsonStr, @Context HttpHeaders httpHeaders,
      @Context Request request) {
    JsonNode requestJson;
    try {
      requestJson = JsonUtils.stringToJsonNode(requestJsonStr);
    } catch (Exception e) {
      return constructQueryExceptionResponse(QueryErrorCode.JSON_PARSING, e.getMessage());
    }
    if (!requestJson.has("sql")) {
      return constructQueryExceptionResponse(QueryErrorCode.JSON_PARSING,
        "JSON Payload is missing the query string field 'sql'");
    }
    String sqlQuery = requestJson.get("sql").asText();
    String traceEnabled = "false";
    if (requestJson.has("trace")) {
      traceEnabled = requestJson.get("trace").toString();
    }
    String queryOptions = null;
    if (requestJson.has("queryOptions")) {
      queryOptions = requestJson.get("queryOptions").asText();
    }
    return executeSqlQueryCatching(httpHeaders, request, sqlQuery, traceEnabled, queryOptions, false);
  }

  @GET
  @Path("sql")
  @ManualAuthorization
  public StreamingOutput handleGetSql(@QueryParam("sql") String sqlQuery, @QueryParam("trace") String traceEnabled,
      @QueryParam("queryOptions") String queryOptions, @Context HttpHeaders httpHeaders) {
    // Only queries, as on the broker: a browser holding credentials must not follow a link that runs a DML statement
    // (e.g. deletes rows)
    return executeSqlQueryCatching(httpHeaders, null, sqlQuery, traceEnabled, queryOptions, true);
  }

  @GET
  @Path(TIME_SERIES_RANGE_ENDPOINT)
  @ManualAuthorization
  @ApiOperation(value = "Prometheus Compatible API for Pinot's Time Series Engine")
  public StreamingOutput handleTimeSeriesQueryRange(@QueryParam("language") String language,
      @QueryParam("query") String query, @QueryParam("start") String start, @QueryParam("end") String end,
      @QueryParam("step") String step, @Context HttpHeaders httpHeaders) {
    return executeTimeSeriesQueryCatching(httpHeaders, language, query, start, end, step);
  }

  @POST
  @Path(TIME_SERIES_POST_ENDPOINT)
  @ManualAuthorization
  @ApiOperation(value = "Query Pinot using the Time Series Engine (Broker Compatible API)")
  @Consumes(MediaType.APPLICATION_JSON)
  public StreamingOutput handleTimeSeriesQueryPost(String requestBody, @Context HttpHeaders httpHeaders) {
    try {
      JsonNode requestJson = JsonUtils.stringToJsonNode(requestBody);
      if (!requestJson.has("query")) {
        return constructQueryExceptionResponse(QueryErrorCode.JSON_PARSING,
            "Payload is missing the query string field 'query'");
      }
      String language = requestJson.has("language") ? requestJson.get("language").asText() : null;
      String query = requestJson.get("query").asText();
      String start = requestJson.has("start") ? requestJson.get("start").asText() : null;
      String end = requestJson.has("end") ? requestJson.get("end").asText() : null;
      String step = requestJson.has("step") ? requestJson.get("step").asText() : null;
      String mode = requestJson.has("mode") ? requestJson.get("mode").asText() : null;

      Map<String, String> queryOptions = new HashMap<>();
      if (requestJson.has("queryOptions") && requestJson.get("queryOptions").isObject()) {
        requestJson.get("queryOptions").properties().forEach(entry -> {
          queryOptions.put(entry.getKey(), entry.getValue().asText());
        });
      }

      return executeTimeSeriesQueryCatching(httpHeaders, language, query, start, end, step, queryOptions, mode, true);
    } catch (WebApplicationException e) {
      throw e;
    } catch (Exception e) {
      LOGGER.error("Caught exception while processing POST timeseries request", e);
      return constructQueryExceptionResponse(QueryErrorCode.INTERNAL, e.getMessage());
    }
  }

  @POST
  @Path("validateMultiStageQuery")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.VALIDATE_MULTI_STAGE_QUERY,
      checkDefaultAccess = true)
  @Authenticate(AccessType.READ)
  public List<MultiStageQueryValidationResponse> validateMultiStageQuery(MultiStageQueryValidationRequest request,
      @Context HttpHeaders httpHeaders) {

    List<String> sqlQueries = request.getSqls();
    String sql = request.getSql();
    List<MultiStageQueryValidationResponse> multiStageQueryValidationResponses = new ArrayList<>();
    if ((sql == null || sql.isEmpty()) && (sqlQueries == null || sqlQueries.isEmpty())) {
      MultiStageQueryValidationResponse multiStageQueryValidationResponse =
          new MultiStageQueryValidationResponse(false, "Request is missing the queries string field 'sql'", null, null);
      multiStageQueryValidationResponses.add(multiStageQueryValidationResponse);
    }
    if (sqlQueries == null || sqlQueries.isEmpty()) {
      sqlQueries = new ArrayList<>();
      sqlQueries.add(sql);
    }
    for (String sqlQuery : sqlQueries) {
      try {
        // Parsed inside the try, so that a query that does not parse (e.g. one using the legacy OPTION(...) syntax
        // while the cluster rejects it) reports a failed compilation for that query rather than failing the request
        Map<String, String> queryOptionsMap = RequestUtils.parseQuery(sqlQuery).getOptions();
        String database = DatabaseUtils.extractDatabaseFromQueryRequest(queryOptionsMap, httpHeaders);
        TableCache tableCache;
        if (CollectionUtils.isNotEmpty(request.getTableConfigs()) && CollectionUtils.isNotEmpty(request.getSchemas())) {
          tableCache =
              new StaticTableCache(request.getTableConfigs(), request.getSchemas(), request.getLogicalTableConfigs(),
                  request.isIgnoreCase());
          LOGGER.info("Validating multi-stage query: {} compilation using static table cache ", sqlQuery);
        } else {
          // Use TableCache from environment if static fields are not specified
          tableCache = _pinotHelixResourceManager.getTableCache();
          LOGGER.info("Validating multi-stage query: {} compilation using Zk table cache", sqlQuery);
        }
        try (QueryEnvironment.CompiledQuery compiledQuery = new QueryEnvironment(database, tableCache, null).compile(
            sqlQuery)) {
          MultiStageQueryValidationResponse multiStageQueryValidationResponse =
              new MultiStageQueryValidationResponse(true, null, null, sqlQuery);
          multiStageQueryValidationResponses.add(multiStageQueryValidationResponse);
        }
      } catch (QueryException e) {
        LOGGER.error("Caught exception while compiling multi-stage query: {}", e.getMessage());
        MultiStageQueryValidationResponse multiStageQueryValidationResponse =
            new MultiStageQueryValidationResponse(false, e.getMessage(), e.getErrorCode(), sqlQuery);
        multiStageQueryValidationResponses.add(multiStageQueryValidationResponse);
      } catch (Exception e) {
        LOGGER.error("Caught exception while validating multi-stage query: {}", e.getMessage());
        MultiStageQueryValidationResponse multiStageQueryValidationResponse =
            new MultiStageQueryValidationResponse(false, "Unexpected error: " + e.getMessage(), QueryErrorCode.UNKNOWN,
                sqlQuery);
        multiStageQueryValidationResponses.add(multiStageQueryValidationResponse);
      }
    }
    return multiStageQueryValidationResponses;
  }

  @POST
  @Path("query/tableNames")
  @Authorize(targetType = TargetType.CLUSTER, action = Actions.Cluster.EXTRACT_TABLE_NAMES, checkDefaultAccess = true)
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  @Authenticate(AccessType.READ)
  @ApiOperation(value = "Extract table names from SQL queries")
  public Set<String> extractTableNames(List<String> sqlQueries, @Context HttpHeaders httpHeaders) {

    Set<String> allTableNames = new HashSet<>();

    if ((sqlQueries == null || sqlQueries.isEmpty())) {
      return allTableNames;
    }

    for (String sqlQuery : sqlQueries) {
      try {
        String[] tableNamesArray = TableNameExtractor.resolveTableName(sqlQuery);
        if (tableNamesArray != null) {
          Collections.addAll(allTableNames, tableNamesArray);
        }
      } catch (Exception e) {
        LOGGER.error("Failed to extract table names from query: {}", sqlQuery, e);
        throw e;
      }
    }
    return allTableNames;
  }

  public static class MultiStageQueryValidationResponse {
    private final boolean _compiledSuccessfully;
    private final String _errorMessage;
    private final QueryErrorCode _errorCode;
    private final String _sql;

    public MultiStageQueryValidationResponse(boolean compiledSuccessfully, @Nullable String errorMessage,
        @Nullable QueryErrorCode errorCode, String sql) {
      _compiledSuccessfully = compiledSuccessfully;
      _errorMessage = errorMessage;
      _errorCode = errorCode;
      _sql = sql;
    }

    public boolean isCompiledSuccessfully() {
      return _compiledSuccessfully;
    }

    @Nullable
    public String getErrorMessage() {
      return _errorMessage;
    }

    @Nullable
    public QueryErrorCode getErrorCode() {
      return _errorCode;
    }

    public String getSql() {
      return _sql;
    }
  }

  public static class MultiStageQueryValidationRequest {
    private final String _sql;
    private final List<TableConfig> _tableConfigs;
    private final List<Schema> _schemas;
    private final List<LogicalTableConfig> _logicalTableConfigs;
    private final boolean _ignoreCase;
    private final List<String> _sqls;

    @JsonCreator
    public MultiStageQueryValidationRequest(@JsonProperty("sql") String sql,
        @JsonProperty("tableConfigs") @Nullable List<TableConfig> tableConfigs,
        @JsonProperty("schemas") @Nullable List<Schema> schemas,
        @JsonProperty("logicalTableConfigs") @Nullable List<LogicalTableConfig> logicalTableConfigs,
        @JsonProperty("sqls") List<String> sqls, @JsonProperty("ignoreCase") boolean ignoreCase) {
      _sql = sql;
      _tableConfigs = tableConfigs;
      _schemas = schemas;
      _logicalTableConfigs = logicalTableConfigs;
      _ignoreCase = ignoreCase;
      _sqls = sqls;
    }

    @Nullable
    public List<String> getSqls() {
      return _sqls;
    }

    @Nullable
    public String getSql() {
      return _sql;
    }

    @Nullable
    public List<TableConfig> getTableConfigs() {
      return _tableConfigs;
    }

    @Nullable
    public List<Schema> getSchemas() {
      return _schemas;
    }

    @Nullable
    public List<LogicalTableConfig> getLogicalTableConfigs() {
      return _logicalTableConfigs;
    }

    public boolean isIgnoreCase() {
      return _ignoreCase;
    }
  }

  private StreamingOutput executeSqlQueryCatching(HttpHeaders httpHeaders, @Nullable Request request,
      String sqlQuery, String traceEnabled, String queryOptions, boolean isGet) {
    try {
      return executeSqlQuery(httpHeaders, request, sqlQuery, traceEnabled, queryOptions, isGet);
    } catch (ProcessingException pe) {
      // Kept on a single line: the message can carry caller-controlled text, e.g. a rejected statement
      LOGGER.error("Caught exception while processing get request {}", LoggerUtils.toSingleLine(pe.getMessage()));
      return constructQueryExceptionResponse(QueryErrorCode.fromErrorCode(pe.getErrorCode()), pe.getMessage());
    } catch (QueryException ex) {
      LOGGER.warn("Caught exception while processing get request {}", LoggerUtils.toSingleLine(ex.getMessage()));
      return constructQueryExceptionResponse(ex.getErrorCode(), ex.getMessage());
    } catch (WebApplicationException wae) {
      LOGGER.error("Caught exception while processing get request", wae);
      throw wae;
    } catch (Exception e) {
      LOGGER.error("Caught unknown exception while processing get request", e);
      return constructQueryExceptionResponse(QueryErrorCode.INTERNAL, e.getMessage());
    }
  }

  private StreamingOutput executeSqlQuery(@Context HttpHeaders httpHeaders, @Nullable Request request,
      String sqlQuery, String traceEnabled, @Nullable String queryOptions, boolean isGet)
      throws Exception {
    // Parse with the exact payload forwarded to the broker, so that the options used to route the query (engine,
    // database) are the ones the broker will apply
    ObjectNode requestJson = getRequestJson(sqlQuery, traceEnabled, queryOptions);
    SqlNodeAndOptions sqlNodeAndOptions = RequestUtils.parseQuery(sqlQuery, requestJson);
    Map<String, String> options = sqlNodeAndOptions.getOptions();
    PinotSqlType sqlType = sqlNodeAndOptions.getSqlType();
    if (sqlType == PinotSqlType.DML) {
      // The text of a DML statement is never logged, see deleteLogMessage: only its kind is traced
      LOGGER.debug("Trace: {}, Running DML statement of type: {}", traceEnabled,
          sqlNodeAndOptions.getSqlNode().getKind());
    } else {
      LOGGER.debug("Trace: {}, Running query: {}", traceEnabled, sqlQuery);
    }
    if (sqlType == PinotSqlType.DDL) {
      throw QueryErrorCode.QUERY_VALIDATION.asException(
          "DDL statements are not supported on /sql; use POST /sql/ddl instead.");
    }
    // GET only runs queries, as on the broker (which rejects every other type with the same error code)
    if (isGet && sqlType != PinotSqlType.DQL) {
      throw QueryErrorCode.SQL_PARSING.asException(
          "Unsupported SQL type - " + sqlType + ", GET /sql only supports DQL; use POST /sql instead.");
    }

    switch (sqlType) {
      case DQL:
        // Determine which engine to used based on query options. Only queries choose an engine: a DML statement
        // passes its options through to the executor.
        boolean isMse = Boolean.parseBoolean(options.get(QueryOptionKey.USE_MULTISTAGE_ENGINE));
        boolean isMseEnabled = _controllerConf.getProperty(
            CommonConstants.Helix.CONFIG_OF_MULTI_STAGE_ENGINE_ENABLED,
            CommonConstants.Helix.DEFAULT_MULTI_STAGE_ENGINE_ENABLED);
        if (isMse && !isMseEnabled) {
          throw QueryErrorCode.INTERNAL.asException("V2 Multi-Stage query engine not enabled.");
        }
        return isMse
            ? getMultiStageQueryResponse(sqlQuery, sqlNodeAndOptions, requestJson, httpHeaders)
            : getQueryResponse(sqlQuery, sqlNodeAndOptions, requestJson, httpHeaders);
      case DML:
        if (sqlNodeAndOptions.getSqlNode() instanceof SqlDelete) {
          return executeDelete(sqlNodeAndOptions, httpHeaders, request);
        }
        Map<String, String> headers = extractHeaders(httpHeaders);
        return output -> {
          try (OutputStream os = output) {
            _sqlQueryExecutor.executeDMLStatement(sqlNodeAndOptions, headers).toOutputStream(os);
          }
        };
      default:
        throw QueryErrorCode.INTERNAL.asException("Unsupported SQL type - " + sqlType);
    }
  }

  /// Executes a `DELETE` once the caller is authorized to delete rows from its table, see [#authorizeDelete].
  ///
  /// The statement is parsed and its table resolved, with the database of the request and in the case it is defined
  /// with, before the caller is authorized to delete rows from the resolved table. The first check that
  /// authenticates the caller is therefore the table-level `READ` check of [#authorizeDelete] (with basic auth, an
  /// unauthenticated caller gets HTTP 401 from it), not a cluster-wide check without a table as a multi-stage query
  /// runs first: the controller [AccessControl] has no authentication-only method, and its cluster-wide check denies
  /// every principal with a table allow-list or exclude-list, which would deny a principal allowed to delete rows
  /// from the table on the controller alone while a broker executes the statement. Running the table lookup before
  /// the first check leaks nothing: no outcome that depends on the table is observable before the caller is
  /// authorized on it, since the table is only then checked not to be a logical table and to exist, and every error
  /// message names the table as the caller wrote it, so that a caller who is not authorized for a table learns
  /// neither whether it exists nor the case it is defined with, nor whether the name is a logical table. The executor
  /// deletes rows from the exact resolved table.
  ///
  /// The executor runs before the response streams, so that an exception it lets escape is mapped to an error
  /// response by [#executeSqlQueryCatching] rather than failing the request with HTTP 500.
  ///
  /// @param request request the statement came with, whose remote address the log line names; null when the
  ///                statement did not come with one
  /// @throws QueryException with [QueryErrorCode#ACCESS_DENIED] if the caller is not authorized, with
  ///                        [QueryErrorCode#QUERY_VALIDATION] if the table is a logical table, with
  ///                        [QueryErrorCode#TABLE_DOES_NOT_EXIST] if the table does not exist, and with the errors of
  ///                        [DataManipulationStatementParser#parse] and [DeleteStatement#resolveTableName]
  private StreamingOutput executeDelete(SqlNodeAndOptions sqlNodeAndOptions, HttpHeaders httpHeaders,
      @Nullable Request request) {
    AccessControl accessControl = _accessControlFactory.create();
    DeleteStatement parsed = (DeleteStatement) DataManipulationStatementParser.parse(sqlNodeAndOptions);
    DeleteStatement statement = parsed.resolveTableName(httpHeaders.getHeaderString(CommonConstants.DATABASE),
        _pinotHelixResourceManager.getTableCache());
    // Authorized on the resolved table, reported with the name as written
    String writtenTableName = parsed.getTableName();
    authorizeDelete(accessControl, statement.getTableName(), writtenTableName, httpHeaders);
    if (statement.isLogicalTable()) {
      throw QueryErrorCode.QUERY_VALIDATION.asException("DELETE does not support logical tables: " + writtenTableName);
    }
    if (!statement.tableExists()) {
      throw QueryErrorCode.TABLE_DOES_NOT_EXIST.asException("Table does not exist: " + writtenTableName);
    }
    if (LOGGER.isInfoEnabled()) {
      // Formats the line and fingerprints the statement: only when the line is logged
      LOGGER.info(deleteLogMessage(statement, sqlNodeAndOptions, httpHeaders, request));
    }
    BrokerResponse response = _sqlQueryExecutor.executeStatement(statement, extractHeaders(httpHeaders));
    return output -> {
      try (OutputStream os = output) {
        response.toOutputStream(os);
      }
    };
  }

  /// Formats the log line of a `DELETE` the executor is about to run: the resolved table, the fingerprint of the
  /// statement in place of the predicate, the option keys and the client of the request, in the format of the
  /// broker's line so that it parses the same way in the logs of both roles, followed by the remote address of the
  /// request, which the broker's line does not log.
  ///
  /// This line never carries the predicate, whatever the brokers log. The broker redacts it with the SQL redaction
  /// mode of its query log, but that mode is a broker instance config (`pinot.broker.query.log.sqlRedaction`) the
  /// controller cannot read, and the literals of the predicate are the very values a privacy-driven delete removes:
  /// the controller logs the fingerprint of the statement instead (`DELETE FROM t WHERE c = ?`, the shape the broker
  /// logs in its `literal_values` mode), which keeps the shape of the statement without its literals, or `REDACTED`
  /// when the statement cannot be fingerprinted. The `DEBUG` trace line of [#executeSqlQuery] logs a DML statement
  /// by its kind rather than by its text for the same reason. A statement the parser rejects is reported like any
  /// other parse failure (its message, which can quote the rejected clause, is logged at `WARN` by
  /// [#executeSqlQueryCatching]).
  ///
  /// The `client` field means the same as the broker's: the client a proxy reports (see [#forwardedClient]), or
  /// [CommonConstants#UNKNOWN] when the request carries no such header. The controller has no equivalent of the
  /// broker's `pinot.broker.request.client.ip.logging` config, so the forwarded client is logged whenever a header
  /// carries one, where the broker logs `unknown` unless that config is enabled. The `remote` field, which the
  /// broker's line does not have, is the remote address of the request, which the caller cannot forge. The option
  /// keys and both addresses are kept on a single line (see [LoggerUtils#toSingleLine]), so that a line ending in a
  /// request option or in a proxy header cannot forge a log record.
  ///
  /// @param sqlNodeAndOptions parsed statement, which is fingerprinted
  /// @param request request the statement came with, null when it did not come with one: the remote address is
  ///                then [CommonConstants#UNKNOWN]
  @VisibleForTesting
  static String deleteLogMessage(DeleteStatement statement, SqlNodeAndOptions sqlNodeAndOptions,
      HttpHeaders httpHeaders, @Nullable Request request) {
    String remoteAddr = request != null ? request.getRemoteAddr() : null;
    String remote = remoteAddr != null ? LoggerUtils.toSingleLine(remoteAddr) : CommonConstants.UNKNOWN;
    return "Executing DELETE on table: " + statement.getTableName() + ", predicate: "
        + fingerprint(statement, sqlNodeAndOptions) + ", options: "
        + LoggerUtils.toSingleLine(statement.getOptions().keySet().toString()) + ", client: "
        + LoggerUtils.toSingleLine(forwardedClient(httpHeaders)) + ", remote: " + remote;
  }

  /// Fingerprint of the statement, its literals replaced with `?`, or `REDACTED` when it cannot be fingerprinted,
  /// so that the log line never carries the literals of the predicate.
  private static String fingerprint(DeleteStatement statement, SqlNodeAndOptions sqlNodeAndOptions) {
    try {
      QueryFingerprint fingerprint = QueryFingerprintUtils.generateFingerprint(sqlNodeAndOptions);
      if (fingerprint != null) {
        return fingerprint.getFingerprint();
      }
      LOGGER.warn("Could not fingerprint a DELETE on table: {}", statement.getTableName());
    } catch (Exception e) {
      LOGGER.warn("Failed to fingerprint a DELETE on table: {}", statement.getTableName(), e);
    }
    return REDACTED;
  }

  /// Client of the request as a proxy reports it, for the log: the `X-Forwarded-For` header, else the `X-Real-IP`
  /// header, else [CommonConstants#UNKNOWN]. The addresses of a comma-separated `X-Forwarded-For` value are joined
  /// with `;`, the value the broker's `HttpRequesterIdentity#getClientIp` logs under `client`, so that the field
  /// parses the same way in the logs of both roles. Both headers are set by the caller unless a proxy overwrites
  /// them, which is why the log line names the remote address of the request as well.
  private static String forwardedClient(HttpHeaders httpHeaders) {
    String forwardedFor = httpHeaders.getHeaderString("X-Forwarded-For");
    if (forwardedFor != null) {
      return forwardedFor.replace(',', ';');
    }
    String realIp = httpHeaders.getHeaderString("X-Real-IP");
    return realIp != null ? realIp : CommonConstants.UNKNOWN;
  }

  /// Authorizes the caller of [#executeDelete] to delete rows from the table. This is the first check the caller
  /// goes through, so it is also the one that authenticates the caller (with basic auth, the table-level `READ`
  /// check throws `NotAuthorizedException`, i.e. HTTP 401, for a missing principal).
  ///
  /// It checks, on the raw table name and in this order, the `READ` access type with the `/sql` endpoint (the request
  /// path, as the authentication filter passes for the other endpoints), the fine-grained [Actions.Table#QUERY]
  /// action, the `DELETE` access type with the `/sql` endpoint and the fine-grained [Actions.Table#DELETE_ROWS]
  /// action. The `READ` and `QUERY` checks are there because the WHERE clause reads the table, the `DELETE` and
  /// `DELETE_ROWS` ones because rows are deleted, as the other deletions of the controller (e.g. of segments) check
  /// `DELETE` on the raw table name. When the resolved name has a type suffix, the fine-grained `QUERY` and
  /// `DELETE_ROWS` actions are then also checked on that name, which the broker checks, so that a fine-grained rule
  /// keyed on the typed name cannot be bypassed by sending the statement to the controller rather than to a broker,
  /// nor a rule keyed on the raw name by adding the suffix.
  ///
  /// This applies no row-level security: the controller [AccessControl] has no
  /// row-level security surface, while a broker denies a `DELETE` on a table its row-level security filters. A
  /// deployment that relies on the row-level security of its brokers must therefore not install an executor that
  /// deletes rows on the controller (see `BaseControllerStarter#createSqlQueryExecutor`), or must enforce equivalent
  /// filtering in that executor, since a statement a broker refuses is otherwise executed here. Unlike the broker,
  /// which has no access type to tell a deletion from a query and denies it by default, an access control that does
  /// not tell access types apart and allows every fine-grained action lets every reader of the table delete rows, as
  /// it lets them delete segments.
  ///
  /// @param tableName resolved table name the caller is authorized on
  /// @param writtenTableName table name as the caller wrote it, which the denial names so that the denial does not
  ///                         reveal the case the table is defined with (i.e. that it exists)
  /// @throws QueryException with [QueryErrorCode#ACCESS_DENIED] if the caller is not authorized, as for queries
  private void authorizeDelete(AccessControl accessControl, String tableName, String writtenTableName,
      HttpHeaders httpHeaders) {
    String rawTableName = TableNameBuilder.extractRawTableName(tableName);
    boolean authorized = accessControl.hasAccess(rawTableName, AccessType.READ, httpHeaders, SQL_ENDPOINT)
        && accessControl.hasAccess(httpHeaders, TargetType.TABLE, rawTableName, Actions.Table.QUERY)
        && accessControl.hasAccess(rawTableName, AccessType.DELETE, httpHeaders, SQL_ENDPOINT)
        && accessControl.hasAccess(httpHeaders, TargetType.TABLE, rawTableName, Actions.Table.DELETE_ROWS);
    if (authorized && !rawTableName.equals(tableName)) {
      // The fine-grained rules keyed on the typed name, which the broker consults
      authorized = accessControl.hasAccess(httpHeaders, TargetType.TABLE, tableName, Actions.Table.QUERY)
          && accessControl.hasAccess(httpHeaders, TargetType.TABLE, tableName, Actions.Table.DELETE_ROWS);
    }
    if (!authorized) {
      throw QueryErrorCode.ACCESS_DENIED.asException(
          "Permission denied to delete rows from table: " + writtenTableName);
    }
  }

  private StreamingOutput getMultiStageQueryResponse(String query, SqlNodeAndOptions sqlNodeAndOptions,
      ObjectNode requestJson, HttpHeaders httpHeaders) {

    // Validate data access
    // we don't have a cross table access control rule so only ADMIN can make request to multi-stage engine.
    AccessControl accessControl = _accessControlFactory.create();
    if (!accessControl.hasAccess(AccessType.READ, httpHeaders, SQL_ENDPOINT)) {
      throw new WebApplicationException("Permission denied", Response.Status.FORBIDDEN);
    }

    String database = DatabaseUtils.extractDatabaseFromQueryRequest(sqlNodeAndOptions.getOptions(), httpHeaders);
    List<String> tableNames = getTableNames(query, sqlNodeAndOptions, database);
    for (String tableName : tableNames) {
      String actualName = _pinotHelixResourceManager.getActualTableName(tableName, database);
      authorizeQueryTable(actualName, accessControl, httpHeaders, SQL_ENDPOINT);
    }
    List<String> instanceIds = getInstanceIds(query, tableNames, database);
    String instanceId = selectRandomInstanceId(instanceIds);
    return sendRequestToBroker(query, instanceId, requestJson, httpHeaders);
  }

  private List<String> getTableNames(String query, SqlNodeAndOptions sqlNodeAndOptions, String database) {
    QueryEnvironment queryEnvironment =
        new QueryEnvironment(database, _pinotHelixResourceManager.getTableCache(), null);
    try {
      try {
        return compileTableNames(queryEnvironment, query, sqlNodeAndOptions);
      } catch (GroupByAliasShadowedByColumnException e) {
        if (sqlNodeAndOptions.getOptions().containsKey(QueryOptionKey.PREFER_SELECT_ALIAS_IN_GROUP_BY)) {
          throw e;
        }
        // The controller does not read the broker config CONFIG_OF_PREFER_SELECT_ALIAS_IN_GROUP_BY, so a query that
        // is valid on the broker can fail here. Table names do not depend on how GROUP BY names resolve, so retry
        // with the option set and let the broker validate the query with its own config.
        try {
          return compileTableNames(queryEnvironment, query, preferSelectAliasInGroupBy(query, sqlNodeAndOptions));
        } catch (Exception retryException) {
          e.addSuppressed(retryException);
          throw e;
        }
      }
    } catch (QueryException e) {
      if (e.getErrorCode() != QueryErrorCode.UNKNOWN) {
        throw e;
      } else {
        throw new QueryException(QueryErrorCode.SQL_PARSING, e);
      }
    } catch (Exception e) {
      throw QueryErrorCode.SQL_PARSING.asException("Unable to find table for this query", e);
    }
  }

  /// Returns the query parsed again, with the options of `sqlNodeAndOptions`, which include the options of the request,
  /// and with [QueryOptionKey#PREFER_SELECT_ALIAS_IN_GROUP_BY] set. The query is parsed again because the validation
  /// modifies the parsed query.
  @VisibleForTesting
  static SqlNodeAndOptions preferSelectAliasInGroupBy(String query, SqlNodeAndOptions sqlNodeAndOptions) {
    Map<String, String> options = new HashMap<>(sqlNodeAndOptions.getOptions());
    options.put(QueryOptionKey.PREFER_SELECT_ALIAS_IN_GROUP_BY, "true");
    SqlNodeAndOptions reparsed = CalciteSqlParser.compileToSqlNodeAndOptions(query);
    return new SqlNodeAndOptions(reparsed.getSqlNode(), reparsed.getSqlType(), options);
  }

  private static List<String> compileTableNames(QueryEnvironment queryEnvironment, String query,
      SqlNodeAndOptions sqlNodeAndOptions) {
    try (QueryEnvironment.CompiledQuery compiledQuery = queryEnvironment.compile(query, sqlNodeAndOptions)) {
      return new ArrayList<>(compiledQuery.getTableNames());
    }
  }

  private List<String> getInstanceIds(String query, List<String> tableNames, String database) {
    List<String> instanceIds;
    if (!tableNames.isEmpty()) {
      // find the unions of all the broker tenant tags of the queried tables.
      Set<String> brokerTenantsUnion = getBrokerTenants(tableNames, database);
      if (brokerTenantsUnion.isEmpty()) {
        throw QueryErrorCode.BROKER_REQUEST_SEND.asException("Unable to find broker tenant for tables: " + tableNames);
      }
      instanceIds = findCommonBrokerInstances(brokerTenantsUnion);
      if (instanceIds.isEmpty()) {
        // No common broker found for table tenants
        LOGGER.error("Unable to find a common broker instance for table tenants. Tables: {}, Tenants: {}", tableNames,
            brokerTenantsUnion);
        throw QueryErrorCode.BROKER_RESOURCE_MISSING.asException(
            "Unable to find a common broker instance for table tenants. Tables: " + tableNames + ", Tenants: "
                + brokerTenantsUnion);
      }
    } else {
      // TODO fail these queries going forward. Added this logic to take care of tautologies like BETWEEN 0 and -1.
      instanceIds = _pinotHelixResourceManager.getAllBrokerInstances();
      LOGGER.error("Unable to find table name from SQL {} thus dispatching to random broker.", query);
    }
    return instanceIds;
  }

  private StreamingOutput getQueryResponse(String query, SqlNodeAndOptions sqlNodeAndOptions, ObjectNode requestJson,
      HttpHeaders httpHeaders) {
    List<String> tables;
    String database;
    try {
      database = DatabaseUtils.extractDatabaseFromQueryRequest(sqlNodeAndOptions.getOptions(), httpHeaders);
    } catch (DatabaseConflictException e) {
      throw QueryErrorCode.QUERY_VALIDATION.asException(e);
    }
    try {
      tables = RequestUtils.getTableNames(CalciteSqlParser.compileSqlNodeToPinotQuery(sqlNodeAndOptions.getSqlNode()))
          .stream().map(name -> _pinotHelixResourceManager.getActualTableName(name, database)).toList();
      Preconditions.checkArgument(!tables.isEmpty(), "Expected a table for a single-stage query");
    } catch (Exception e) {
      LOGGER.error("Caught exception while compiling query: {}", query, e);

      // Check if the query is a v2 supported query
      if (ParserUtils.canCompileWithMultiStageEngine(query, database, _pinotHelixResourceManager.getTableCache())) {
        throw QueryErrorCode.SQL_PARSING.asException(
            "It seems that the query is only supported by the multi-stage query engine, please retry the query using "
                + "the multi-stage query engine "
                + "(https://docs.pinot.apache.org/developers/advanced/v2-multi-stage-query-engine)");
      } else {
        throw QueryErrorCode.SQL_PARSING.asException(e);
      }
    }
    // Keep the routing table selection unchanged, but require access to every source in the parsed request.
    AccessControl accessControl = _accessControlFactory.create();
    // Single-stage providers historically receive the Query action as the READ endpoint.
    String rawTableName = authorizeQueryTable(tables.getFirst(), accessControl, httpHeaders, Actions.Table.QUERY);
    for (int i = 1; i < tables.size(); i++) {
      authorizeQueryTable(tables.get(i), accessControl, httpHeaders, Actions.Table.QUERY);
    }
    // Get brokers for the resource table.
    List<String> instanceIds = _pinotHelixResourceManager.getBrokerInstancesFor(rawTableName);
    String instanceId = selectRandomInstanceId(instanceIds);
    return sendRequestToBroker(query, instanceId, requestJson, httpHeaders);
  }

  /// Authorize the resolved query target and its physical sources before selecting a broker.
  /// A typed name must satisfy policies on both the raw table and the requested physical table.
  private String authorizeQueryTable(String tableName, AccessControl accessControl, HttpHeaders headers,
      String endpointUrl) {
    TableCache tableCache = _pinotHelixResourceManager.getTableCache();
    String logicalName = tableCache.getActualLogicalTableName(tableName);
    LogicalTableConfig logical = logicalName != null ? tableCache.getLogicalTableConfig(logicalName) : null;
    Set<String> sources = logical != null ? logical.getPhysicalTableConfigMap().keySet() : Set.of(tableName);
    for (String source : sources) {
      String rawName = TableNameBuilder.extractRawTableName(source);
      if (!accessControl.hasAccess(rawName, AccessType.READ, headers, endpointUrl)
          || !accessControl.hasAccess(headers, TargetType.TABLE, rawName, Actions.Table.QUERY)
          || (!rawName.equals(source)
              && !accessControl.hasAccess(headers, TargetType.TABLE, source, Actions.Table.QUERY))) {
        throw QueryErrorCode.ACCESS_DENIED.asException();
      }
    }
    if (logical != null && !accessControl.hasAccess(headers, TargetType.TABLE, logicalName, Actions.Table.QUERY)) {
      throw QueryErrorCode.ACCESS_DENIED.asException();
    }
    return TableNameBuilder.extractRawTableName(logical != null ? logicalName : tableName);
  }

  // given a list of tables, returns the list of tableConfigs
  private Set<String> getBrokerTenants(List<String> tableNames, String database) {
    Set<String> brokerTenants = new HashSet<>(tableNames.size());
    List<String> tablesNotFound = new ArrayList<>(tableNames.size());
    for (String tableName : tableNames) {
      boolean found = false;
      String actualTableName = _pinotHelixResourceManager.getActualTableName(tableName, database);
      if (_pinotHelixResourceManager.hasRealtimeTable(actualTableName)) {
        brokerTenants.add(Objects.requireNonNull(_pinotHelixResourceManager.getRealtimeTableConfig(actualTableName))
            .getTenantConfig().getBroker());
        found = true;
      }
      if (_pinotHelixResourceManager.hasOfflineTable(actualTableName)) {
        brokerTenants.add(Objects.requireNonNull(_pinotHelixResourceManager.getOfflineTableConfig(actualTableName))
            .getTenantConfig().getBroker());
        found = true;
      }

      if (!found) {
        actualTableName = _pinotHelixResourceManager.getActualLogicalTableName(tableName, database);
        LogicalTableConfig logicalTableConfig =
            _pinotHelixResourceManager.getLogicalTableConfig(actualTableName);
        if (logicalTableConfig != null) {
          brokerTenants.add(logicalTableConfig.getBrokerTenant());
          found = true;
        }
      }

      if (!found) {
        tablesNotFound.add(tableName);
      }
    }

    if (!tablesNotFound.isEmpty()) {
      throw QueryErrorCode.TABLE_DOES_NOT_EXIST.asException(
          "Unable to find table in cluster, table does not exist for tables: " + tablesNotFound);
    }
    return brokerTenants;
  }

  private String selectRandomInstanceId(List<String> instanceIds) {
    if (instanceIds.isEmpty()) {
      throw QueryErrorCode.BROKER_RESOURCE_MISSING.asException("No broker found for query");
    }

    instanceIds.retainAll(_pinotHelixResourceManager.getOnlineInstanceList());
    if (instanceIds.isEmpty()) {
      throw QueryErrorCode.BROKER_INSTANCE_MISSING.asException("No online broker found for query");
    }

    // Send query to a random broker.
    return instanceIds.get(ThreadLocalRandom.current().nextInt(instanceIds.size()));
  }

  private List<String> findCommonBrokerInstances(Set<String> brokerTenants) {
    Stream<InstanceConfig> brokerInstanceConfigs = _pinotHelixResourceManager.getAllBrokerInstanceConfigs().stream();
    for (String brokerTenant : brokerTenants) {
      brokerInstanceConfigs = brokerInstanceConfigs.filter(
          instanceConfig -> instanceConfig.containsTag(TagNameUtils.getBrokerTagForTenant(brokerTenant)));
    }
    return brokerInstanceConfigs.map(InstanceConfig::getInstanceName).collect(Collectors.toList());
  }

  private StreamingOutput sendRequestToBroker(String query, String instanceId, ObjectNode requestJson,
      HttpHeaders httpHeaders) {
    InstanceConfig instanceConfig = getInstanceConfig(instanceId);
    String hostName = getHost(instanceConfig);
    String protocol = _controllerConf.getControllerBrokerProtocol();
    int port = getPort(instanceConfig);
    String url = getQueryURL(protocol, hostName, port);

    // Forward client-supplied headers
    Map<String, String> headers = extractHeaders(httpHeaders);

    return sendRequestRaw(url, "POST", query, requestJson, headers);
  }

  private ObjectNode getRequestJson(String query, String traceEnabled, String queryOptions) {
    ObjectNode requestJson = JsonUtils.newObjectNode();
    requestJson.put("sql", query);
    if (traceEnabled != null && !traceEnabled.isEmpty()) {
      requestJson.put("trace", traceEnabled);
    }
    if (queryOptions != null && !queryOptions.isEmpty()) {
      requestJson.put("queryOptions", queryOptions);
    }
    return requestJson;
  }

  private String getQueryURL(String protocol, String hostName, int port) {
    return String.format("%s://%s:%d/query/sql", protocol, hostName, port);
  }

  public void sendRequestRaw(String urlStr, String method, String requestStr, Map<String, String> headers,
      OutputStream outputStream) {
    HttpURLConnection conn = null;
    try {
      LOGGER.info("Sending {} request to: {}", method, urlStr);
      final URL url = new URL(urlStr);
      conn = (HttpURLConnection) url.openConnection();
      conn.setRequestMethod(method);
      conn.setRequestProperty("Accept-Encoding", "gzip");
      conn.setRequestProperty("http.keepAlive", "true");
      conn.setRequestProperty("default", "true");

      // Set headers
      if (headers != null) {
        headers.forEach(conn::setRequestProperty);
      }

      // Handle POST request body
      if ("POST".equalsIgnoreCase(method)) {
        conn.setDoOutput(true);
        final byte[] requestBytes = requestStr.getBytes(StandardCharsets.UTF_8);
        conn.setRequestProperty("Content-Length", String.valueOf(requestBytes.length));

        try (final OutputStream os = new BufferedOutputStream(conn.getOutputStream())) {
          os.write(requestBytes);
          os.flush();
        }
      }

      final int responseCode = conn.getResponseCode();

      if (responseCode == HttpURLConnection.HTTP_FORBIDDEN) {
        throw new WebApplicationException("Permission denied", Response.Status.FORBIDDEN);
      } else if (responseCode != HttpURLConnection.HTTP_OK) {
        InputStream errorStream = conn.getErrorStream();
        String errorMessage = errorStream != null ? IOUtils.toString(errorStream, StandardCharsets.UTF_8) : "Unknown";
        throw new IOException("HTTP error code: " + responseCode + ". Root Cause: " + errorMessage);
      }
      IOUtils.copy(conn.getInputStream(), outputStream);
    } catch (final Exception ex) {
      LOGGER.error("Caught exception while sending {} request", method, ex);
      Utils.rethrowException(ex);
      throw new AssertionError("Should not reach this");
    } finally {
      if (conn != null) {
        conn.disconnect();
      }
    }
  }

  public StreamingOutput sendRequestRaw(String url, String method, String query, ObjectNode requestJson,
      Map<String, String> headers) {
    return outputStream -> {
      final long startTime = System.currentTimeMillis();
      sendRequestRaw(url, method, requestJson.toString(), headers, outputStream);
      final long queryTime = System.currentTimeMillis() - startTime;
      LOGGER.info("Query: {} Time: {}ms", query, queryTime);
    };
  }

  private static StreamingOutput constructQueryExceptionResponse(QueryErrorCode errorCode, String message) {
    return outputStream -> {
      try (OutputStream os = outputStream) {
        new BrokerResponseNative(errorCode, message).toOutputStream(os);
      }
    };
  }

  private StreamingOutput executeTimeSeriesQueryCatching(HttpHeaders httpHeaders, String language, String query,
      String start, String end, String step) {
    return executeTimeSeriesQueryCatching(httpHeaders, language, query, start, end, step, Map.of(), null, false);
  }

  private StreamingOutput executeTimeSeriesQueryCatching(HttpHeaders httpHeaders, String language, String query,
      String start, String end, String step, Map<String, String> queryOptions, String mode,
      boolean useBrokerCompatibleApi) {
    try {
      LOGGER.debug("Language: {}, Query: {}, Start: {}, End: {}, Step: {}, UseBrokerAPI: {}",
          language, query, start, end, step, useBrokerCompatibleApi);
      String instanceId = retrieveBrokerForTimeSeriesQuery(query, language, start, end, httpHeaders,
          useBrokerCompatibleApi ? TIME_SERIES_POST_ENDPOINT : TIME_SERIES_RANGE_ENDPOINT);
      return sendTimeSeriesRequestToBroker(language, query, start, end, step, queryOptions, mode, instanceId,
          httpHeaders, useBrokerCompatibleApi);
    } catch (QueryException ex) {
      if (ex.getErrorCode() == QueryErrorCode.ACCESS_DENIED) {
        throw new WebApplicationException("Permission denied", ex, Response.Status.FORBIDDEN);
      }
      LOGGER.warn("Caught exception while processing timeseries request {}", ex.getMessage());
      return constructQueryExceptionResponse(ex.getErrorCode(), ex.getMessage());
    } catch (WebApplicationException wae) {
      LOGGER.error("Caught exception while processing timeseries request", wae);
      throw wae;
    } catch (Exception e) {
      LOGGER.error("Caught unknown exception while processing timeseries request", e);
      return constructQueryExceptionResponse(QueryErrorCode.INTERNAL, e.getMessage());
    }
  }

  private String retrieveBrokerForTimeSeriesQuery(String query, String language, String start, String end,
      HttpHeaders httpHeaders, String endpointUrl) {
    TimeSeriesLogicalPlanner planner = TimeSeriesQueryEnvironment.buildLogicalPlanner(language, _controllerConf);
    TimeSeriesLogicalPlanResult planResult = planner.plan(
        new RangeTimeSeriesRequest(language, query, Integer.parseInt(start), Long.parseLong(end),
            60L, Duration.ofMinutes(1), 100, 100, "", Map.of()),
        new TimeSeriesTableMetadataProvider(_pinotHelixResourceManager.getTableCache()));
    AccessControl accessControl = _accessControlFactory.create();
    String tableName = planner.getTableName(planResult);
    Set<String> targets = new HashSet<>(TimeSeriesQueryEnvironment.leafTableNames(planResult.getPlanNode()));
    targets.add(tableName);
    for (String target : targets) {
      authorizeQueryTable(_pinotHelixResourceManager.getActualTableName(target, null), accessControl, httpHeaders,
          endpointUrl);
    }
    String rawTableName = TableNameBuilder.extractRawTableName(tableName);
    List<String> instanceIds = _pinotHelixResourceManager.getBrokerInstancesFor(rawTableName);
    return selectRandomInstanceId(instanceIds);
  }


  private StreamingOutput sendTimeSeriesRequestToBroker(String language, String query, String start, String end,
      String step, Map<String, String> queryOptions, String mode, String instanceId, HttpHeaders httpHeaders,
      boolean useBrokerCompatibleApi) {
    InstanceConfig instanceConfig = getInstanceConfig(instanceId);
    String hostName = getHost(instanceConfig);
    String protocol = _controllerConf.getControllerBrokerProtocol();
    int port = getPort(instanceConfig);

    // Forward client-supplied headers
    Map<String, String> headers = extractHeaders(httpHeaders);

    if (useBrokerCompatibleApi) {
      // Use POST /query/timeseries endpoint (broker compatible API)
      String url = String.format("%s://%s:%d/query/timeseries", protocol, hostName, port);
      ObjectNode requestJson = JsonUtils.newObjectNode();
      requestJson.put("query", query);
      if (language != null && !language.isEmpty()) {
        requestJson.put("language", language);
      }
      if (start != null && !start.isEmpty()) {
        requestJson.put("start", start);
      }
      if (end != null && !end.isEmpty()) {
        requestJson.put("end", end);
      }
      if (step != null && !step.isEmpty()) {
        requestJson.put("step", step);
      }
      if (mode != null && !mode.isEmpty()) {
        requestJson.put("mode", mode);
      }
      if (queryOptions != null && !queryOptions.isEmpty()) {
        ObjectNode queryOptionsNode = JsonUtils.newObjectNode();
        queryOptions.forEach(queryOptionsNode::put);
        requestJson.set("queryOptions", queryOptionsNode);
      }
      return sendRequestRaw(url, "POST", query, requestJson, headers);
    } else {
      // Use GET /timeseries/api/v1/query_range endpoint (Prometheus compatible API)
      String url = getTimeSeriesQueryURL(protocol, hostName, port, language, query, start, end, step);
      return sendRequestRaw(url, "GET", query, JsonUtils.newObjectNode(), headers);
    }
  }

  private String getTimeSeriesQueryURL(String protocol, String hostName, int port, String language, String query,
      String start, String end, String step) {
    try {
      URIBuilder uriBuilder = new URIBuilder().setScheme(protocol).setHost(hostName).setPort(port)
          .setPath("/timeseries/api/v1/query_range").addParameter("language", language);
      // Add optional parameters
      if (query != null && !query.isEmpty()) {
        uriBuilder.addParameter("query", query);
      }
      if (start != null && !start.isEmpty()) {
        uriBuilder.addParameter("start", start);
      }
      if (end != null && !end.isEmpty()) {
        uriBuilder.addParameter("end", end);
      }
      if (step != null && !step.isEmpty()) {
        uriBuilder.addParameter("step", step);
      }
      return uriBuilder.build().toString();
    } catch (Exception e) {
      throw new RuntimeException("Failed to build timeseries query URL", e);
    }
  }

  private Map<String, String> extractHeaders(HttpHeaders httpHeaders) {
    return httpHeaders.getRequestHeaders().entrySet().stream()
      .filter(entry -> !entry.getValue().isEmpty())
      .collect(Collectors.toMap(Entry::getKey, entry -> entry.getValue().get(0)));
  }

  private InstanceConfig getInstanceConfig(String instanceId) {
    InstanceConfig instanceConfig = _pinotHelixResourceManager.getHelixInstanceConfig(instanceId);
    if (instanceConfig == null) {
      LOGGER.error("Instance {} not found", instanceId);
      throw QueryErrorCode.INTERNAL.asException();
    }
    return instanceConfig;
  }

  private String getHost(InstanceConfig instanceConfig) {
    String hostName = instanceConfig.getHostName();
    // Backward-compatible with legacy hostname of format 'Broker_<hostname>'
    if (hostName.startsWith(CommonConstants.Helix.PREFIX_OF_BROKER_INSTANCE)) {
      hostName = hostName.substring(CommonConstants.Helix.BROKER_INSTANCE_PREFIX_LENGTH);
    }
    return hostName;
  }

  private int getPort(InstanceConfig instanceConfig) {
    return _controllerConf.getControllerBrokerPortOverride() > 0 ? _controllerConf.getControllerBrokerPortOverride()
        : Integer.parseInt(instanceConfig.getPort());
  }
}
