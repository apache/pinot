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
package org.apache.pinot.common.utils.fetcher;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.net.InetAddresses;
import java.io.File;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.message.BasicHeader;
import org.apache.pinot.common.exception.HttpErrorStatusException;
import org.apache.pinot.common.utils.FileUploadDownloadClient;
import org.apache.pinot.common.utils.RoundRobinURIProvider;
import org.apache.pinot.common.utils.http.HttpClient;
import org.apache.pinot.common.utils.http.HttpClientConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.retry.AttemptsExceededException;
import org.apache.pinot.spi.utils.retry.RetriableOperationException;
import org.apache.pinot.spi.utils.retry.RetryPolicies;


public class HttpSegmentFetcher extends BaseSegmentFetcher {
  protected FileUploadDownloadClient _httpClient;
  public static final String CONNECTION_REQUEST_TIMEOUT_CONFIG_KEY =
      "http.request.connectionRequestTimeoutMs";
  public static final String SOCKET_TIMEOUT_CONFIG_KEY = "http.request.socketTimeoutMs";
  private int _connectionRequestTimeoutMs;
  private int _socketTimeoutMs;

  /// Upload and stored downloads validate resolved addresses, disable redirects and only log the source host.
  private enum FetchMode {
    NORMAL, UPLOAD, STORED;

    boolean isGuarded() {
      return this != NORMAL;
    }
  }

  @VisibleForTesting
  void setHttpClient(FileUploadDownloadClient httpClient) {
    _httpClient = httpClient;
  }

  @VisibleForTesting
  public int getConnectionRequestTimeoutMs() {
    return _connectionRequestTimeoutMs;
  }

  @VisibleForTesting
  public int getSocketTimeoutMs() {
    return _socketTimeoutMs;
  }


  @Override
  protected void doInit(PinotConfiguration config) {
    if (_httpClient == null) {
      _httpClient = new FileUploadDownloadClient(HttpClientConfig.newBuilder(config).build());
    }
    _connectionRequestTimeoutMs =
        config.getProperty(CONNECTION_REQUEST_TIMEOUT_CONFIG_KEY, HttpClient.DEFAULT_CONNECTION_REQUEST_TIMEOUT_MS);
    _socketTimeoutMs = config.getProperty(SOCKET_TIMEOUT_CONFIG_KEY, HttpClient.DEFAULT_SOCKET_TIMEOUT_MS);
  }

  @Override
  public void fetchSegmentToLocal(URI downloadURI, File dest)
      throws Exception {
    fetchSegmentToLocal(downloadURI, dest, FetchMode.NORMAL);
  }

  void fetchSegmentToLocalForUpload(URI downloadURI, File dest)
      throws Exception {
    fetchSegmentToLocal(downloadURI, dest, FetchMode.UPLOAD);
  }

  void fetchStoredSegmentToLocal(URI downloadURI, File dest)
      throws Exception {
    fetchSegmentToLocal(downloadURI, dest, FetchMode.STORED);
  }

  private void fetchSegmentToLocal(URI downloadURI, File dest, FetchMode mode)
      throws Exception {
    RoundRobinURIProvider uriProvider = createUriProvider(downloadURI, mode);
    List<Header> httpHeaders = getHostHeaders(downloadURI);
    int retryCount = getRetryCount(uriProvider);

    _logger.info("Retry downloading for {} times. retryCount from pinot server config: {}, number of IP addresses for "
        + "download source {}", retryCount, _retryCount, uriProvider.numAddresses(),
        mode.isGuarded() ? downloadURI.getHost() : downloadURI);
    RetryPolicies.exponentialBackoffRetryPolicy(retryCount, _retryWaitMs, _retryDelayScaleFactor).attempt(() -> {
      URI uri = uriProvider.next();
      Object source = mode.isGuarded() ? downloadURI.getHost() : uri;
      try {
        int statusCode = mode.isGuarded()
            ? _httpClient.downloadFileWithoutRedirects(uri, dest, _authProvider, httpHeaders,
                _connectionRequestTimeoutMs, _socketTimeoutMs)
            : _httpClient.downloadFile(uri, dest, _authProvider, httpHeaders, _connectionRequestTimeoutMs,
                _socketTimeoutMs);
        _logger.info("Downloaded segment from: {} to: {} of size: {}; Response status code: {}", source, dest,
            dest.length(), statusCode);
        return true;
      } catch (HttpErrorStatusException e) {
        int statusCode = e.getStatusCode();
        if (statusCode == HttpStatus.SC_NOT_FOUND || statusCode >= 500) {
          // Temporary exception
          // 404 is treated as a temporary exception, as the downloadURI may be backed by multiple hosts,
          // if singe host is down, can retry with another host.
          _logger.warn("Got temporary error status code: {} while downloading segment from: {} to: {}", statusCode,
              source, dest, e);
          return false;
        } else {
          // Permanent exception
          _logger.error("Got permanent error status code: {} while downloading segment from: {} to: {}, won't retry",
              statusCode, source, dest, e);
          throw e;
        }
      } catch (Exception e) {
        if (mode.isGuarded()) {
          _logger.warn("Could not download segment from {}: {}", source, e.getClass().getSimpleName());
        } else {
          _logger.warn("Caught exception while downloading segment from: {} to: {}", source, dest, e);
        }
        return false;
      }
    });
  }

  private static RoundRobinURIProvider createUriProvider(URI downloadURI, FetchMode mode)
      throws UnknownHostException, URISyntaxException {
    // Resolve once and rotate through the same addresses on retries, even when DNS results are cached.
    RoundRobinURIProvider uriProvider = new RoundRobinURIProvider(List.of(downloadURI), true);
    if (mode.isGuarded()) {
      validateAddresses(downloadURI.getHost(), uriProvider, mode == FetchMode.STORED);
    }
    return uriProvider;
  }

  private static List<Header> getHostHeaders(URI originalURI) {
    // Preserve the original hostname for load balancers that reject requests addressed directly to an IP.
    String host = originalURI.getHost();
    if (InetAddresses.isInetAddress(host)) {
      return List.of();
    }
    int port = originalURI.getPort();
    return List.of(new BasicHeader(HttpHeaders.HOST, port == -1 ? host : host + ":" + port));
  }

  @VisibleForTesting
  static void validateAddresses(String host, RoundRobinURIProvider uriProvider, boolean trustedStoredOrigin) {
    // The server policy approves stored origins before resolution, including controller hostnames on the same host.
    boolean allowLoopback = trustedStoredOrigin || InetAddresses.isUriInetAddress(host);
    for (int i = 0; i < uriProvider.numAddresses(); i++) {
      InetAddress address = InetAddresses.forUriString(uriProvider.next().getHost());
      if (address.isAnyLocalAddress() || address.isLinkLocalAddress() || address.isMulticastAddress()
          || (address.isLoopbackAddress() && !allowLoopback) || isReservedIPv4Address(address)) {
        throw new IllegalArgumentException("HTTP segment source resolves to a restricted address");
      }
    }
  }

  private static boolean isReservedIPv4Address(InetAddress address) {
    if (!(address instanceof Inet4Address)) {
      return false;
    }
    byte[] bytes = address.getAddress();
    int first = Byte.toUnsignedInt(bytes[0]);
    return first == 0 || first >= 240;
  }

  private int getRetryCount(RoundRobinURIProvider uriProvider) {
    // Use the minimal value of configured retry count and number of IP addresses.
    return Math.min(_retryCount, uriProvider.numAddresses());
  }

  @Override
  public File fetchUntarSegmentToLocalStreamed(URI downloadURI, File dest, long maxStreamRateInByte,
      AtomicInteger attempts)
      throws Exception {
    return fetchUntarSegmentToLocalStreamed(downloadURI, dest, maxStreamRateInByte, attempts, FetchMode.NORMAL);
  }

  File fetchAndStreamUntarStoredSegmentToLocal(URI downloadURI, File dest, long maxStreamRateInByte,
      AtomicInteger attempts)
      throws Exception {
    return fetchUntarSegmentToLocalStreamed(downloadURI, dest, maxStreamRateInByte, attempts, FetchMode.STORED);
  }

  private File fetchUntarSegmentToLocalStreamed(URI downloadURI, File dest, long maxStreamRateInByte,
      AtomicInteger attempts, FetchMode mode)
      throws Exception {
    RoundRobinURIProvider uriProvider = createUriProvider(downloadURI, mode);
    List<Header> httpHeaders = getHostHeaders(downloadURI);
    int retryCount = getRetryCount(uriProvider);

    AtomicReference<File> ret = new AtomicReference<>(); // return the untared segment directory
    _logger.info("Retry downloading for {} times. retryCount from pinot server config: {}, number of IP addresses for "
        + "download source {}", retryCount, _retryCount, uriProvider.numAddresses(),
        mode.isGuarded() ? downloadURI.getHost() : downloadURI);
    int tries;
    try {
      tries =
          RetryPolicies.exponentialBackoffRetryPolicy(retryCount, _retryWaitMs, _retryDelayScaleFactor).attempt(() -> {
            URI uri = uriProvider.next();
            Object source = mode.isGuarded() ? downloadURI.getHost() : uri;
            try {
              ret.set(mode.isGuarded()
                  ? _httpClient.downloadUntarFileStreamedWithoutRedirects(uri, dest, _authProvider, httpHeaders,
                      maxStreamRateInByte, _connectionRequestTimeoutMs, _socketTimeoutMs)
                  : _httpClient.downloadUntarFileStreamed(uri, dest, _authProvider, httpHeaders, maxStreamRateInByte,
                      _connectionRequestTimeoutMs, _socketTimeoutMs));

              return true;
            } catch (HttpErrorStatusException e) {
              int statusCode = e.getStatusCode();
              if (statusCode == HttpStatus.SC_NOT_FOUND || statusCode >= 500) {
                // Temporary exception
                // 404 is treated as a temporary exception, as the downloadURI may be backed by multiple hosts,
                // if singe host is down, can retry with another host.
                _logger.warn("Got temporary error status code: {} while downloading segment from: {} to: {}",
                    statusCode, source, dest, e);
                return false;
              } else {
                // Permanent exception
                _logger.error(
                    "Got permanent error status code: {} while downloading segment from: {} to: {}, won't retry",
                    statusCode, source, dest, e);
                throw e;
              }
            } catch (Exception e) {
              if (mode.isGuarded()) {
                _logger.warn("Could not stream segment from {}: {}", source, e.getClass().getSimpleName());
              } else {
                _logger.warn("Caught exception while downloading segment from: {} to: {}", source, dest, e);
              }
              return false;
            }
          });
    } catch (AttemptsExceededException e) {
      attempts.set(e.getAttempts());
      throw e;
    } catch (RetriableOperationException e) {
      attempts.set(e.getAttempts());
      throw e;
    }
    attempts.set(tries);
    return ret.get();
  }

  @Override
  protected File fetchUntarSegmentToLocalWithoutRetry(URI uri, File dest, long maxStreamRateInByte)
      throws Exception {
    return _httpClient.downloadUntarFileStreamed(uri, dest, _authProvider, getHostHeaders(uri), maxStreamRateInByte,
        _connectionRequestTimeoutMs, _socketTimeoutMs);
  }

  @Override
  public void fetchSegmentToLocalWithoutRetry(URI uri, File dest)
      throws Exception {
    try {
      int statusCode = _httpClient.downloadFile(uri, dest, _authProvider);
      _logger.info("Try to download the segment from: {} to: {} of size: {}; Response status code: {}", uri, dest,
          dest.length(), statusCode);
      // In case of download failure, throw exception.
      if (statusCode >= 300) {
        throw new HttpErrorStatusException("Failed to download segment", statusCode);
      }
    } catch (Exception e) {
      _logger.warn("Caught exception while downloading segment from: {} to: {}", uri, dest, e);
      throw e;
    }
  }
}
