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
package org.apache.pinot.server.warmup;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.annotations.VisibleForTesting;
import io.grpc.Deadline;
import java.net.URI;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.HttpVersion;
import org.apache.hc.core5.util.Timeout;
import org.apache.pinot.common.auth.AuthProviderUtils;
import org.apache.pinot.common.exception.HttpErrorStatusException;
import org.apache.pinot.common.utils.SimpleHttpResponse;
import org.apache.pinot.common.utils.http.HttpClient;
import org.apache.pinot.common.utils.http.HttpClientConfig;
import org.apache.pinot.common.utils.tls.TlsUtils;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.spi.utils.retry.RetryPolicies;
import org.apache.pinot.spi.utils.retry.RetryPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PageCacheWarmupQueryUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(PageCacheWarmupQueryUtils.class);
  private static final HttpClient HTTP_CLIENT
      = new HttpClient(HttpClientConfig.DEFAULT_HTTP_CLIENT_CONFIG, TlsUtils.getSslContext());
  private static final RetryPolicy DEFAULT_RETRY_POLICY = RetryPolicies.exponentialBackoffRetryPolicy(3, 3000L, 2.0f);
  // Keep service headers on the Controller selected by Helix. Preserve the HTTP client's timeout defaults.
  private static final RequestConfig AUTHENTICATED_REQUEST_CONFIG = RequestConfig.custom()
      .setRedirectsEnabled(false)
      .setResponseTimeout(Timeout.ofMilliseconds(HttpClient.GET_REQUEST_SOCKET_TIMEOUT_MS))
      .setConnectionRequestTimeout(Timeout.ofMilliseconds(HttpClient.DEFAULT_CONNECTION_REQUEST_TIMEOUT_MS))
      .build();

  private PageCacheWarmupQueryUtils() {
  }

  @Nullable
  public static List<String> getWarmupQueries(String tableNameWithType, URI controllerUri) {
    return getWarmupQueries(tableNameWithType, controllerUri, null, null);
  }

  @Nullable
  static List<String> getWarmupQueries(String tableNameWithType, URI controllerUri,
      @Nullable AuthProvider authProvider, @Nullable Deadline deadline) {
    return getWarmupQueries(tableNameWithType, controllerUri, authProvider, deadline, HTTP_CLIENT,
        DEFAULT_RETRY_POLICY);
  }

  @VisibleForTesting
  @Nullable
  static List<String> getWarmupQueries(String tableNameWithType, URI controllerUri, @Nullable AuthProvider authProvider,
      @Nullable Deadline deadline, HttpClient client, RetryPolicy retryPolicy) {
    try {
      String tableName = TableNameBuilder.extractRawTableName(tableNameWithType);
      TableType tableType = TableNameBuilder.getTableTypeFromTableName(tableNameWithType);
      assert tableType != null : "Table type cannot be null for table: " + tableNameWithType;
      URI warmupQueriesUri = new URI(controllerUri + "/pagecache/queries/" + tableName + "?tableType=" + tableType);
      AtomicReference<List<String>> queries = new AtomicReference<>();
      retryPolicy.attempt(() -> {
        if (deadline != null && deadline.isExpired()) {
          return true;
        }
        try {
          // Dynamic providers may rotate credentials between attempts.
          List<Header> headers = AuthProviderUtils.toRequestHeaders(authProvider);
          // A blocking provider can return after the warmup has timed out.
          if (deadline != null && deadline.isExpired()) {
            return true;
          }
          HttpGet request = new HttpGet(warmupQueriesUri);
          request.setVersion(HttpVersion.HTTP_1_1);
          request.setHeader(HttpHeaders.CONTENT_TYPE, HttpClient.JSON_CONTENT_TYPE);
          if (!headers.isEmpty()) {
            request.setConfig(AUTHENTICATED_REQUEST_CONFIG);
            headers.forEach(request::addHeader);
          }
          SimpleHttpResponse response = HttpClient.wrapAndThrowHttpException(
              client.sendRequest(request, HttpClient.GET_REQUEST_SOCKET_TIMEOUT_MS));
          if (response.getStatusCode() == HttpStatus.SC_OK) {
            String responseBody = response.getResponse();
            List<String> resultQueries = JsonUtils.stringToObject(responseBody, new TypeReference<>() {
            });
            queries.set(resultQueries); // Set the value inside AtomicReference
            LOGGER.info("Fetched {} warmup queries for table: {}", resultQueries.size(), tableNameWithType);
            return true;
          } else if (response.getStatusCode() == HttpStatus.SC_NOT_FOUND) {
            LOGGER.warn("No queries found in deep store for table: {}", tableNameWithType);
            queries.set(List.of()); // Set empty list if no queries found
            return true;
          } else {
            LOGGER.error("Failed to get warmup queries for table: {}, status: {}", tableNameWithType,
                response.getStatusCode());
            return deadline != null && deadline.isExpired();
          }
        } catch (Exception e) {
          if (deadline != null && deadline.isExpired()) {
            return true;
          }
          if (e instanceof HttpErrorStatusException httpError) {
            LOGGER.error("Failed to get warmup queries for table: {}, status: {}", tableNameWithType,
                httpError.getStatusCode());
          } else {
            LOGGER.error("Failed to get warmup queries for table: {}, cause: {}", tableNameWithType,
                e.getClass().getSimpleName());
          }
          return false;
        }
      });
      return queries.get();
    } catch (Exception e) {
      LOGGER.error("Error when getting queries from deep store for table: {}", tableNameWithType, e);
      return null;
    }
  }
}
