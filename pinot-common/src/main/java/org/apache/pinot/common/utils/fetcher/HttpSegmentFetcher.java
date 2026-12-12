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
import java.util.LinkedList;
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
    fetchSegmentToLocal(downloadURI, dest, false, false);
  }

  void fetchSegmentToLocalForUpload(URI downloadURI, File dest)
      throws Exception {
    fetchSegmentToLocal(downloadURI, dest, true, false);
  }

  void fetchStoredSegmentToLocal(URI downloadURI, File dest)
      throws Exception {
    fetchSegmentToLocal(downloadURI, dest, true, true);
  }

  private void fetchSegmentToLocal(URI downloadURI, File dest, boolean guarded, boolean trustedStoredOrigin)
      throws Exception {
    // Create a RoundRobinURIProvider to round robin IP addresses when retry uploading. Otherwise may always try to
    // download from a same broken host as: 1) DNS may not RR the IP addresses 2) OS cache the DNS resolution result.
    RoundRobinURIProvider uriProvider = new RoundRobinURIProvider(List.of(downloadURI), true);
    if (guarded) {
      validateAddresses(downloadURI.getHost(), uriProvider, trustedStoredOrigin);
    }

    int retryCount = getRetryCount(uriProvider);

    _logger.info("Retry downloading for {} times. retryCount from pinot server config: {}, number of IP addresses for "
        + "download source {}", retryCount, _retryCount, uriProvider.numAddresses(),
        guarded ? downloadURI.getHost() : downloadURI);
    RetryPolicies.exponentialBackoffRetryPolicy(retryCount, _retryWaitMs, _retryDelayScaleFactor).attempt(() -> {
      URI uri = uriProvider.next();
      Object source = guarded ? downloadURI.getHost() : uri;
      try {
        String hostName = downloadURI.getHost();
        int port = downloadURI.getPort();
        // If the original download address is specified as host name, need add a "HOST" HTTP header to the HTTP
        // request. Otherwise, if the download address is a LB address, when the LB be configured as "disallow direct
        // access by IP address", downloading will fail.
        List<Header> httpHeaders = new LinkedList<>();
        if (!InetAddresses.isInetAddress(hostName)) {
          httpHeaders.add(new BasicHeader(HttpHeaders.HOST, hostName + ":" + port));
        }
        int statusCode = guarded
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
        if (guarded) {
          _logger.warn("Could not download segment from {}: {}", source, e.getClass().getSimpleName());
        } else {
          _logger.warn("Caught exception while downloading segment from: {} to: {}", source, dest, e);
        }
        return false;
      }
    });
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
    return fetchUntarSegmentToLocalStreamed(downloadURI, dest, maxStreamRateInByte, attempts, false);
  }

  File fetchAndStreamUntarStoredSegmentToLocal(URI downloadURI, File dest, long maxStreamRateInByte,
      AtomicInteger attempts)
      throws Exception {
    return fetchUntarSegmentToLocalStreamed(downloadURI, dest, maxStreamRateInByte, attempts, true);
  }

  private File fetchUntarSegmentToLocalStreamed(URI downloadURI, File dest, long maxStreamRateInByte,
      AtomicInteger attempts, boolean guarded)
      throws Exception {
    // Create a RoundRobinURIProvider to round robin IP addresses when retry uploading. Otherwise, may always try to
    // download from a same broken host as: 1) DNS may not RR the IP addresses 2) OS cache the DNS resolution result.
    RoundRobinURIProvider uriProvider = new RoundRobinURIProvider(List.of(downloadURI), true);
    if (guarded) {
      validateAddresses(downloadURI.getHost(), uriProvider, true);
    }

    int retryCount = getRetryCount(uriProvider);

    AtomicReference<File> ret = new AtomicReference<>(); // return the untared segment directory
    _logger.info("Retry downloading for {} times. retryCount from pinot server config: {}, number of IP addresses for "
        + "download source {}", retryCount, _retryCount, uriProvider.numAddresses(),
        guarded ? downloadURI.getHost() : downloadURI);
    int tries;
    try {
      tries =
          RetryPolicies.exponentialBackoffRetryPolicy(retryCount, _retryWaitMs, _retryDelayScaleFactor).attempt(() -> {
            URI uri = uriProvider.next();
            Object source = guarded ? downloadURI.getHost() : uri;
            try {
              String hostName = downloadURI.getHost();
              int port = downloadURI.getPort();
              // If the original download address is specified as host name, need add a "HOST" HTTP header to the HTTP
              // request. Otherwise, if the download address is a LB address, when the LB be configured as "disallow
              // direct
              // access by IP address", downloading will fail.
              List<Header> httpHeaders = new LinkedList<>();
              if (!InetAddresses.isInetAddress(hostName)) {
                httpHeaders.add(new BasicHeader(HttpHeaders.HOST, hostName + ":" + port));
              }
              ret.set(guarded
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
              if (guarded) {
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
    String hostName = uri.getHost();
    int port = uri.getPort();
    // If the original download address is specified as host name, need add a "HOST" HTTP header to the HTTP
    // request. Otherwise, if the download address is a LB address, when the LB be configured as "disallow direct
    // access by IP address", downloading will fail.
    List<Header> httpHeaders = new LinkedList<>();
    if (!InetAddresses.isInetAddress(hostName)) {
      httpHeaders.add(new BasicHeader(HttpHeaders.HOST, hostName + ":" + port));
    }
    return _httpClient.downloadUntarFileStreamed(uri, dest, _authProvider, httpHeaders, maxStreamRateInByte,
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
