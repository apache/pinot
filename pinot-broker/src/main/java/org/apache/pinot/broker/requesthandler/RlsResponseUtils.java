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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.common.response.BrokerResponse;
import org.apache.pinot.common.response.broker.BrokerResponseNative;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2;
import org.apache.pinot.common.response.broker.BrokerResponseNativeV2.StatKey;
import org.apache.pinot.common.response.broker.QueryProcessingException;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.sql.parsers.rewriter.RlsUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Response handling for queries with a row-level security (RLS) filter: it hides the stats that show the layout of
/// the whole table, and it withholds the error messages, which can quote a row.
///
/// Stateless and thread-safe.
public class RlsResponseUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(RlsResponseUtils.class);

  /// The multi-stage stats that show the layout of the whole table.
  private static final List<StatKey> TABLE_LAYOUT_STAT_KEYS = List.of(StatKey.TOTAL_DOCS,
      StatKey.NUM_SEGMENTS_QUERIED, StatKey.NUM_SEGMENTS_PROCESSED, StatKey.NUM_SEGMENTS_MATCHED,
      StatKey.NUM_CONSUMING_SEGMENTS_QUERIED, StatKey.NUM_CONSUMING_SEGMENTS_PROCESSED,
      StatKey.NUM_CONSUMING_SEGMENTS_MATCHED, StatKey.NUM_SEGMENTS_PRUNED_BY_BROKER,
      StatKey.NUM_SEGMENTS_PRUNED_BY_SERVER, StatKey.NUM_SEGMENTS_PRUNED_INVALID, StatKey.NUM_SEGMENTS_PRUNED_BY_LIMIT,
      StatKey.NUM_SEGMENTS_PRUNED_BY_VALUE);

  private RlsResponseUtils() {
  }

  /// Sets to 0 the stats that show the layout of the whole table: the total number of documents, and the number of
  /// segments queried, processed, matched and pruned. A table that holds only the rows of the tenant has a different
  /// layout, so these values cannot be emulated.
  ///
  /// A new server already leaves these stats out under RLS. The broker also hides them, for an old server.
  ///
  /// Call this after the broker logs the query, so that the broker query log keeps the real values.
  public static void hideTableLayoutStats(BrokerResponse brokerResponse) {
    if (brokerResponse instanceof BrokerResponseNative) {
      BrokerResponseNative response = (BrokerResponseNative) brokerResponse;
      response.setTotalDocs(0);
      response.setNumSegmentsQueried(0);
      response.setNumSegmentsProcessed(0);
      response.setNumSegmentsMatched(0);
      response.setNumConsumingSegmentsQueried(0);
      response.setNumConsumingSegmentsProcessed(0);
      response.setNumConsumingSegmentsMatched(0);
      response.setNumSegmentsPrunedByBroker(0);
      response.setNumSegmentsPrunedByServer(0);
      response.setNumSegmentsPrunedInvalid(0);
      response.setNumSegmentsPrunedByLimit(0);
      response.setNumSegmentsPrunedByValue(0);
    } else if (brokerResponse instanceof BrokerResponseNativeV2) {
      BrokerResponseNativeV2 response = (BrokerResponseNativeV2) brokerResponse;
      for (StatKey key : TABLE_LAYOUT_STAT_KEYS) {
        response.removeBrokerStat(key);
      }
    }
  }

  /// Withholds the error messages of the response to a query that RLS applies to. The caller checks that the broker
  /// enables row-column-level auth.
  ///
  /// An error message says what failed, and when an expression failed on a row it quotes the row: a scalar function
  /// that throws is reported with its arguments, a cast with the string it could not parse, a date function with the
  /// text it could not parse. The principal writes the query, so it can make an expression fail on purpose, and a
  /// message must never quote a row the principal is not allowed to see. The servers evaluate the expressions of a
  /// query only on the rows its row filter allows, and the broker rejects cross-table functions under row filters, so
  /// no known path does that today. This method is a second line of defense, for a path that is missed now or opened
  /// by a later change: it keeps the data out of the message altogether.
  ///
  /// RLS applies when the response says that row filters were applied or the query options hold an
  /// [RlsUtils#extractRlsFilters(Map)] entry. Both engines write the entry into the options map of the request for
  /// every table the principal has row filters on, so the entry is there even when the query failed after the filters
  /// were attached and the error response does not have the flag set.
  ///
  /// Each error keeps its code, and its message is replaced by one that names the request. The original messages go
  /// to the broker log under the request id, where an administrator can find them. A message that is only the default
  /// message of its code says nothing about the data and is kept, which also leaves the shared responses of
  /// [BrokerResponseNative] unchanged. A replacement is a new [QueryProcessingException], because the broker shares
  /// some of them between requests.
  ///
  /// @param requestId the request the response answers, named in the replacement messages and in the log
  /// @param queryOptions the options of the query as the request handler left them, if any
  /// @param brokerResponse the response to the query, whose error list is changed in place
  public static void redactErrorMessages(long requestId, @Nullable Map<String, String> queryOptions,
      BrokerResponse brokerResponse) {
    // Checked first, because most responses have no errors and the options would otherwise be scanned for each one.
    List<QueryProcessingException> exceptions = brokerResponse.getExceptions();
    if (exceptions == null || exceptions.isEmpty()) {
      return;
    }
    if (!brokerResponse.getRLSFiltersApplied() && !hasRowFilters(queryOptions)) {
      return;
    }
    List<String> withheld = null;
    for (int i = 0; i < exceptions.size(); i++) {
      QueryProcessingException exception = exceptions.get(i);
      int errorCode = exception.getErrorCode();
      QueryErrorCode queryErrorCode = getQueryErrorCode(errorCode);
      if (queryErrorCode != null && queryErrorCode.getDefaultMessage().equals(exception.getMessage())) {
        continue;
      }
      if (withheld == null) {
        withheld = new ArrayList<>();
      }
      withheld.add(exception.toString());
      exceptions.set(i, new QueryProcessingException(errorCode, getRedactedMessage(requestId, errorCode,
          queryErrorCode)));
    }
    if (withheld != null) {
      LOGGER.info("Request {}: withheld {} error message(s) from the response because row-level security applies to "
          + "the query: {}", requestId, withheld.size(), withheld);
    }
  }

  /// Returns whether `queryOptions` holds a row filter, which the request handler writes into the options of a query
  /// that row filters apply to.
  public static boolean hasRowFilters(@Nullable Map<String, String> queryOptions) {
    return queryOptions != null && !RlsUtils.extractRlsFilters(queryOptions).isEmpty();
  }

  /// Returns the exception to throw in place of `thrown`, which a query that RLS applies to failed with and which
  /// would otherwise reach the client with its message. The query still fails the way it did, only without the
  /// details: the REST resource answers with HTTP 500, so a client that waits on the call still sees it fail, and
  /// whoever catches the exception assigns the error code it did before.
  ///
  /// A [QueryException] becomes a [QueryException] with the same code. Any other exception becomes a
  /// [RuntimeException], which carries no code, so the caller falls back to its own: the handler of an `IN_SUBQUERY`
  /// subquery, for one, reports such a failure as [QueryErrorCode#QUERY_EXECUTION]. The message names the request, as
  /// [#redactErrorMessages] writes it, and the exception has no cause, as the cause holds the original message.
  /// `thrown` is logged with its stack trace under the request id.
  public static Exception getRedactedException(long requestId, Exception thrown) {
    LOGGER.error("Request {}: the query failed with an exception, whose message is withheld from the client because "
        + "row-level security applies to the query", requestId, thrown);
    if (thrown instanceof QueryException) {
      QueryErrorCode queryErrorCode = ((QueryException) thrown).getErrorCode();
      return new QueryException(queryErrorCode, getRedactedMessage(requestId, queryErrorCode.getId(), queryErrorCode));
    }
    return new RuntimeException(getRedactedMessage(requestId, "Query failed"));
  }

  /// Returns the [QueryErrorCode] with id `errorCode`, or null when there is none.
  @Nullable
  private static QueryErrorCode getQueryErrorCode(int errorCode) {
    try {
      return QueryErrorCode.fromErrorCode(errorCode);
    } catch (IllegalArgumentException e) {
      return null;
    }
  }

  private static String getRedactedMessage(long requestId, int errorCode, @Nullable QueryErrorCode queryErrorCode) {
    // A few codes have an empty default message, which would make the message start with ": ".
    String name = queryErrorCode != null && !queryErrorCode.getDefaultMessage().isEmpty()
        ? queryErrorCode.getDefaultMessage()
        : "Error " + errorCode;
    return getRedactedMessage(requestId, name);
  }

  private static String getRedactedMessage(long requestId, String name) {
    return name + ": error details are withheld because row-level security applies to this query. An administrator "
        + "can find them in the broker log under request id " + requestId + ".";
  }
}
