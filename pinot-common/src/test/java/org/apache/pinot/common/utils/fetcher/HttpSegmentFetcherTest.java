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

import com.sun.net.httpserver.HttpServer;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.commons.io.FileUtils;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.pinot.common.exception.HttpErrorStatusException;
import org.apache.pinot.common.utils.FileUploadDownloadClient;
import org.apache.pinot.common.utils.RoundRobinURIProvider;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.retry.AttemptsExceededException;
import org.apache.pinot.spi.utils.retry.RetriableOperationException;
import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.apache.pinot.common.utils.fetcher.HttpSegmentFetcher.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


public class HttpSegmentFetcherTest {
  private static final String SEGMENT_NAME = "testSegment";
  private static final File SEGMENT_FILE = new File(FileUtils.getTempDirectory(), SEGMENT_NAME);

  private PinotConfiguration _fetcherConfig;

  @BeforeClass
  public void setUp() {
    _fetcherConfig = new PinotConfiguration();
    _fetcherConfig.setProperty(BaseSegmentFetcher.RETRY_COUNT_CONFIG_KEY, 3);
    _fetcherConfig.setProperty(BaseSegmentFetcher.RETRY_WAIT_MS_CONFIG_KEY, 10);
    _fetcherConfig.setProperty(BaseSegmentFetcher.RETRY_DELAY_SCALE_FACTOR_CONFIG_KEY, 1.1);
    _fetcherConfig.setProperty(CONNECTION_REQUEST_TIMEOUT_CONFIG_KEY, 1000);
    _fetcherConfig.setProperty(SOCKET_TIMEOUT_CONFIG_KEY, 1000);
  }

  private HttpSegmentFetcher getSegmentFetcher(FileUploadDownloadClient client) {
    HttpSegmentFetcher segmentFetcher;
    if (ThreadLocalRandom.current().nextBoolean()) {
      segmentFetcher = new HttpsSegmentFetcher();
    } else {
      segmentFetcher = new HttpSegmentFetcher();
    }

    segmentFetcher.init(_fetcherConfig);
    segmentFetcher.setHttpClient(client);

    Assert.assertEquals(segmentFetcher.getSocketTimeoutMs(), 1000);
    Assert.assertEquals(segmentFetcher.getConnectionRequestTimeoutMs(), 1000);
    return segmentFetcher;
  }

  @Test
  public void testFetchSegmentToLocalSucceedAtFirstAttempt()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    when(client.downloadFile(any(), any(), any())).thenReturn(200);
    HttpSegmentFetcher segmentFetcher = getSegmentFetcher(client);
    List<URI> uris = List.of(new URI("http://h1:8080"), new URI("http://h2:8080"));
    segmentFetcher.fetchSegmentToLocal(SEGMENT_NAME, () -> uris, SEGMENT_FILE);
  }

  @Test(expectedExceptions = AttemptsExceededException.class)
  public void testFetchSegmentToLocalAllDownloadAttemptsFailed()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    // All attempts failed
    when(client.downloadFile(any(), any(), any())).thenReturn(300);
    HttpSegmentFetcher segmentFetcher = getSegmentFetcher(client);
    List<URI> uris = List.of(new URI("http://h1:8080"), new URI("http://h2:8080"));
    segmentFetcher.fetchSegmentToLocal(SEGMENT_NAME, () -> uris, SEGMENT_FILE);
  }

  @Test
  public void testFetchSegmentToLocalSuccessAfterRetry()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    // The first two attempts failed and the last attempt succeeded
    when(client.downloadFile(any(), any(), any())).thenReturn(300).thenReturn(300).thenReturn(200);
    HttpSegmentFetcher segmentFetcher = getSegmentFetcher(client);
    List<URI> uris = List.of(new URI("http://h1:8080"), new URI("http://h2:8080"));
    segmentFetcher.fetchSegmentToLocal(SEGMENT_NAME, () -> uris, SEGMENT_FILE);
  }

  @Test
  public void testFetchSegmentToLocalSuccessAfterFirstTwoAttemptsFoundNoPeerServers()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    // The download always succeeds
    when(client.downloadFile(any(), any(), any())).thenReturn(200);
    HttpSegmentFetcher segmentFetcher = getSegmentFetcher(client);
    List<URI> uris = List.of(new URI("http://h1:8080"), new URI("http://h2:8080"));
    // The first two attempts found NO peers hosting the segment, and the last one found two servers
    //noinspection unchecked
    Supplier<List<URI>> uriSupplier = mock(Supplier.class);
    when(uriSupplier.get()).thenReturn(List.of()).thenReturn(List.of()).thenReturn(uris);
    segmentFetcher.fetchSegmentToLocal(SEGMENT_NAME, uriSupplier, SEGMENT_FILE);
  }

  @Test(expectedExceptions = AttemptsExceededException.class)
  public void testFetchSegmentToLocalFailureWithNoPeerServers()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    // The download always succeeds
    when(client.downloadFile(any(), any(), any())).thenReturn(200);
    HttpSegmentFetcher segmentFetcher = getSegmentFetcher(client);
    List<URI> uris = List.of();
    segmentFetcher.fetchSegmentToLocal(SEGMENT_NAME, () -> uris, SEGMENT_FILE);
  }

  @Test
  public void testGuardedFetchValidatesResolvedAddresses()
      throws Exception {
    URI publicAddress = URI.create("https://192.0.2.10/segment");
    validateAddresses("staging.example", new RoundRobinURIProvider(List.of(publicAddress), false), false);
    for (String host : List.of("169.254.1.2", "0.0.0.0")) {
      URI restricted = URI.create("https://" + host + "/segment");
      RoundRobinURIProvider addresses = new RoundRobinURIProvider(List.of(publicAddress, restricted), false);
      Assert.expectThrows(IllegalArgumentException.class,
          () -> validateAddresses("staging.example", addresses, false));
      Assert.expectThrows(IllegalArgumentException.class,
          () -> validateAddresses("controller.example.test", addresses, true));
    }

    URI local = URI.create("http://127.0.1.1/segment");
    RoundRobinURIProvider loopback = new RoundRobinURIProvider(List.of(local), false);
    for (String host : List.of("localhost", "controller.example.test")) {
      Assert.expectThrows(IllegalArgumentException.class, () -> validateAddresses(host, loopback, false));
      validateAddresses(host, loopback, true);
    }
  }

  @Test
  public void testStoredSegmentUsesGuardedStreams()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    URI uri = URI.create("https://localhost/segment");
    when(client.downloadUntarFileStreamedWithoutRedirects(any(), any(), any(),
        argThat(headers -> headers.size() == 1 && HttpHeaders.HOST.equals(headers.get(0).getName())
            && "localhost".equals(headers.get(0).getValue())), anyLong(), anyInt(), anyInt())).thenReturn(SEGMENT_FILE);
    HttpSegmentFetcher fetcher = getSegmentFetcher(client);
    AtomicInteger attempts = new AtomicInteger();
    Assert.assertEquals(fetcher.fetchAndStreamUntarStoredSegmentToLocal(uri, SEGMENT_FILE, -1, attempts), SEGMENT_FILE);
    Assert.assertEquals(attempts.get(), 0);
  }

  @Test
  public void testUploadFetchDoesNotFollowRedirects()
      throws Exception {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    File dest = Files.createTempFile("upload-segment", ".tar.gz").toFile();
    try (FileUploadDownloadClient client = new FileUploadDownloadClient()) {
      server.createContext("/redirect", exchange -> {
        exchange.getResponseHeaders().set("Location", "/segment");
        exchange.sendResponseHeaders(HttpStatus.SC_MOVED_TEMPORARILY, -1);
        exchange.close();
      });
      server.createContext("/segment", exchange -> {
        exchange.sendResponseHeaders(HttpStatus.SC_OK, 1);
        exchange.getResponseBody().write(0);
        exchange.close();
      });
      server.start();
      HttpSegmentFetcher fetcher = new HttpSegmentFetcher();
      fetcher.setHttpClient(client);
      fetcher.init(_fetcherConfig);
      URI redirect = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/redirect");

      RetriableOperationException exception = Assert.expectThrows(RetriableOperationException.class,
          () -> fetcher.fetchSegmentToLocalForUpload(redirect, dest));
      Assert.assertTrue(exception.getCause() instanceof HttpErrorStatusException);
      Assert.assertEquals(((HttpErrorStatusException) exception.getCause()).getStatusCode(),
          HttpStatus.SC_MOVED_TEMPORARILY);
      Assert.assertEquals(dest.length(), 0L);

      RetriableOperationException streamed = Assert.expectThrows(RetriableOperationException.class,
          () -> fetcher.fetchAndStreamUntarStoredSegmentToLocal(redirect, dest, -1, new AtomicInteger()));
      Assert.assertTrue(streamed.getCause() instanceof HttpErrorStatusException);
      Assert.assertEquals(((HttpErrorStatusException) streamed.getCause()).getStatusCode(),
          HttpStatus.SC_MOVED_TEMPORARILY);

      fetcher.fetchSegmentToLocal(redirect, dest);
      Assert.assertEquals(dest.length(), 1L);
    } finally {
      server.stop(0);
      FileUtils.deleteQuietly(dest);
    }
  }

  @Test
  public void testFetchUntarSegmentToLocalStreamedSucceedAtFirstAttempt()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    when(client.downloadUntarFileStreamed(any(), any(), any(), any(), anyLong(), anyInt(), anyInt())).thenReturn(
        SEGMENT_FILE);
    HttpSegmentFetcher segmentFetcher = getSegmentFetcher(client);
    List<URI> uris = List.of(new URI("http://h1:8080"), new URI("http://h2:8080"));
    File result = segmentFetcher.fetchUntarSegmentToLocalStreamed(SEGMENT_NAME, () -> uris, SEGMENT_FILE, -1);
    Assert.assertEquals(result, SEGMENT_FILE);
  }

  @Test(expectedExceptions = AttemptsExceededException.class)
  public void testFetchUntarSegmentToLocalStreamedAllDownloadAttemptsFailed()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    // All attempts failed
    when(client.downloadUntarFileStreamed(any(), any(), any(), any(), anyLong(), anyInt(), anyInt())).thenThrow(
        new IOException("Failed to download"));
    HttpSegmentFetcher segmentFetcher = getSegmentFetcher(client);
    List<URI> uris = List.of(new URI("http://h1:8080"), new URI("http://h2:8080"));
    segmentFetcher.fetchUntarSegmentToLocalStreamed(SEGMENT_NAME, () -> uris, SEGMENT_FILE, -1);
  }

  @Test
  public void testFetchUntarSegmentToLocalStreamedSuccessAfterRetry()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    // The first two attempts failed and the last attempt succeeded
    when(client.downloadUntarFileStreamed(any(), any(), any(), any(), anyLong(), anyInt(), anyInt())).thenThrow(
        new IOException("Failed to download")).thenThrow(new IOException("Failed to download"))
        .thenReturn(SEGMENT_FILE);
    HttpSegmentFetcher segmentFetcher = getSegmentFetcher(client);
    List<URI> uris = List.of(new URI("http://h1:8080"), new URI("http://h2:8080"));
    File result = segmentFetcher.fetchUntarSegmentToLocalStreamed(SEGMENT_NAME, () -> uris, SEGMENT_FILE, -1);
    Assert.assertEquals(result, SEGMENT_FILE);
  }

  @Test(expectedExceptions = AttemptsExceededException.class)
  public void testFetchUntarSegmentToLocalStreamedFailureWithNoPeerServers()
      throws Exception {
    FileUploadDownloadClient client = mock(FileUploadDownloadClient.class);
    when(client.downloadUntarFileStreamed(any(), any(), any(), any(), anyLong(), anyInt(), anyInt())).thenReturn(
        SEGMENT_FILE);
    HttpSegmentFetcher segmentFetcher = getSegmentFetcher(client);
    List<URI> uris = List.of();
    segmentFetcher.fetchUntarSegmentToLocalStreamed(SEGMENT_NAME, () -> uris, SEGMENT_FILE, -1);
  }
}
