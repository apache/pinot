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

import io.grpc.Deadline;
import java.net.URI;
import java.util.List;
import java.util.Map;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.pinot.common.utils.SimpleHttpResponse;
import org.apache.pinot.common.utils.http.HttpClient;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.retry.RetryPolicies;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;


/// Checks outbound warmup requests with a separate in-memory HTTP client mock per test.
public class PageCacheWarmupQueryUtilsTest {
  private static final URI CONTROLLER = URI.create("https://controller.example:9443");
  private static final long TIMEOUT_MS = HttpClient.GET_REQUEST_SOCKET_TIMEOUT_MS;

  @Test
  public void testServerInstanceAuth()
      throws Exception {
    PinotConfiguration config = new PinotConfiguration(Map.of("pinot.server.instance.auth.token", "Basic example"),
        Map.of());
    HttpGet request = getRequest(config);
    assertEquals(request.getUri(), CONTROLLER.resolve("/pagecache/queries/sales.orders?tableType=OFFLINE"));
    assertEquals(request.getFirstHeader(HttpHeaders.AUTHORIZATION).getValue(), "Basic example");
    assertFalse(request.getConfig().isRedirectsEnabled());
    assertEquals(request.getConfig().getResponseTimeout().toMilliseconds(), TIMEOUT_MS);
  }

  @Test
  public void testNoInstanceCredentials()
      throws Exception {
    PinotConfiguration config = new PinotConfiguration(Map.of("pinot.server.segment.uploader.auth.token", "unused"),
        Map.of());
    assertFalse(getRequest(config).containsHeader(HttpHeaders.AUTHORIZATION));
  }

  private static HttpGet getRequest(PinotConfiguration config)
      throws Exception {
    AuthProvider provider = PageCacheWarmupServerQueryExecutor.createControllerAuthProvider(config);
    HttpClient client = mock(HttpClient.class);
    when(client.sendRequest(any(HttpGet.class), eq(TIMEOUT_MS))).thenReturn(new SimpleHttpResponse(HttpStatus.SC_OK,
        "[]"));
    assertEquals(PageCacheWarmupQueryUtils.getWarmupQueries("sales.orders_OFFLINE", CONTROLLER, provider, null, client,
        RetryPolicies.noDelayRetryPolicy(1)), List.of());
    ArgumentCaptor<HttpGet> request = ArgumentCaptor.forClass(HttpGet.class);
    verify(client).sendRequest(request.capture(), eq(TIMEOUT_MS));
    return request.getValue();
  }

  @Test
  public void testDeadlineExpiresDuringCredentialLookup() {
    Deadline deadline = mock(Deadline.class);
    AuthProvider provider = mock(AuthProvider.class);
    when(provider.getRequestHeaders()).thenAnswer(invocation -> {
      when(deadline.isExpired()).thenReturn(true);
      return Map.of(HttpHeaders.AUTHORIZATION, "Bearer expired");
    });
    HttpClient client = mock(HttpClient.class);
    assertNull(PageCacheWarmupQueryUtils.getWarmupQueries("sales.orders_OFFLINE", CONTROLLER, provider, deadline,
        client, RetryPolicies.noDelayRetryPolicy(1)));
    verify(provider).getRequestHeaders();
    verifyNoInteractions(client);
  }

  @Test
  public void testRetryRefreshesCredentials()
      throws Exception {
    AuthProvider provider = mock(AuthProvider.class);
    when(provider.getRequestHeaders()).thenReturn(Map.of(HttpHeaders.AUTHORIZATION, "Bearer first"))
        .thenReturn(Map.of(HttpHeaders.AUTHORIZATION, "Bearer second"));
    HttpClient client = mock(HttpClient.class);
    when(client.sendRequest(any(HttpGet.class), eq(TIMEOUT_MS)))
        .thenReturn(new SimpleHttpResponse(HttpStatus.SC_UNAUTHORIZED, "Expired"))
        .thenReturn(new SimpleHttpResponse(HttpStatus.SC_OK, "[\"SELECT 1\"]"));
    assertEquals(PageCacheWarmupQueryUtils.getWarmupQueries("sales.orders_OFFLINE", CONTROLLER, provider, null, client,
        RetryPolicies.noDelayRetryPolicy(2)), List.of("SELECT 1"));
    ArgumentCaptor<HttpGet> requests = ArgumentCaptor.forClass(HttpGet.class);
    verify(client, times(2)).sendRequest(requests.capture(), eq(TIMEOUT_MS));
    assertEquals(requests.getAllValues().get(0).getFirstHeader(HttpHeaders.AUTHORIZATION).getValue(), "Bearer first");
    HttpGet second = requests.getAllValues().get(1);
    assertEquals(second.getHeaders(HttpHeaders.AUTHORIZATION).length, 1);
    assertEquals(second.getFirstHeader(HttpHeaders.AUTHORIZATION).getValue(), "Bearer second");
  }
}
