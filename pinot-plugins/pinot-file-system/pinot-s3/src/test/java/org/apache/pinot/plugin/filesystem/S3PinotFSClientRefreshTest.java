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
package org.apache.pinot.plugin.filesystem;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.Test;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;


/// Regression tests for concurrent credential refresh in [S3PinotFS]: a
/// 401/403 refresh must not close the client that other threads are still
/// using, and simultaneous auth failures must refresh only once.
public class S3PinotFSClientRefreshTest {

  private static final URI FILE_URI = URI.create("s3://test-bucket/file.txt");

  /// An [S3PinotFS] whose refresh installs a mock client instead of building
  /// a real one from config.
  private static final class RefreshableS3PinotFS extends S3PinotFS {
    private final S3Client _refreshedClient;
    private final AtomicInteger _refreshCount = new AtomicInteger();

    RefreshableS3PinotFS(S3Client refreshedClient) {
      _refreshedClient = refreshedClient;
    }

    @Override
    ClientHolder createClientHolder() {
      _refreshCount.incrementAndGet();
      return new ClientHolder(_refreshedClient, null, null);
    }
  }

  private static S3Exception forbidden() {
    return (S3Exception) S3Exception.builder().statusCode(403).message("Forbidden").build();
  }

  private static HeadObjectResponse headResponse(long contentLength) {
    return HeadObjectResponse.builder().contentLength(contentLength).build();
  }

  @Test
  public void testRefreshDoesNotCloseClientWithRequestInFlight()
      throws Exception {
    S3Client oldClient = mock(S3Client.class);
    S3Client newClient = mock(S3Client.class);
    RefreshableS3PinotFS fs = new RefreshableS3PinotFS(newClient);
    fs.init(oldClient);

    CountDownLatch inFlightEntered = new CountDownLatch(1);
    CountDownLatch releaseInFlight = new CountDownLatch(1);
    AtomicInteger oldCalls = new AtomicInteger();
    when(oldClient.headObject(any(HeadObjectRequest.class))).thenAnswer(invocation -> {
      if (oldCalls.incrementAndGet() == 1) {
        // First request stays in flight on the old client.
        inFlightEntered.countDown();
        assertTrue(releaseInFlight.await(10, TimeUnit.SECONDS));
        return headResponse(11L);
      }
      // Second request fails auth and triggers the refresh.
      throw forbidden();
    });
    when(newClient.headObject(any(HeadObjectRequest.class))).thenReturn(headResponse(22L));

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<Long> inFlight = executor.submit(() -> fs.length(FILE_URI));
      assertTrue(inFlightEntered.await(10, TimeUnit.SECONDS));

      // This call refreshes and retries on the new client.
      assertEquals(fs.length(FILE_URI), 22L);
      assertEquals(fs._refreshCount.get(), 1);
      // The old client must stay open while the first request is in flight.
      verify(oldClient, never()).close();

      releaseInFlight.countDown();
      assertEquals(inFlight.get(10, TimeUnit.SECONDS).longValue(), 11L);
      // Once the last lease on the retired client is released, it closes.
      verify(oldClient, times(1)).close();
      verify(newClient, never()).close();
    } finally {
      releaseInFlight.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testConcurrentAuthFailuresRefreshOnlyOnce()
      throws Exception {
    S3Client oldClient = mock(S3Client.class);
    S3Client newClient = mock(S3Client.class);
    RefreshableS3PinotFS fs = new RefreshableS3PinotFS(newClient);
    fs.init(oldClient);

    when(oldClient.headObject(any(HeadObjectRequest.class))).thenThrow(forbidden());
    when(newClient.headObject(any(HeadObjectRequest.class))).thenReturn(headResponse(7L));

    ExecutorService executor = Executors.newFixedThreadPool(4);
    try {
      List<Future<Long>> futures = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        futures.add(executor.submit(() -> fs.length(FILE_URI)));
      }
      for (Future<Long> future : futures) {
        assertEquals(future.get(10, TimeUnit.SECONDS).longValue(), 7L);
      }
    } finally {
      executor.shutdownNow();
    }
    assertEquals(fs._refreshCount.get(), 1);
    verify(oldClient, times(1)).close();
    verify(newClient, never()).close();
  }

  @Test
  public void testOpenStreamKeepsClientAliveAcrossRefresh()
      throws Exception {
    S3Client oldClient = mock(S3Client.class);
    S3Client newClient = mock(S3Client.class);
    RefreshableS3PinotFS fs = new RefreshableS3PinotFS(newClient);
    fs.init(oldClient);

    ResponseInputStream<GetObjectResponse> responseStream = new ResponseInputStream<>(
        GetObjectResponse.builder().build(), new ByteArrayInputStream(new byte[]{1, 2, 3}));
    when(oldClient.getObject(any(GetObjectRequest.class))).thenReturn(responseStream);

    InputStream stream = fs.open(FILE_URI);
    fs.initOrRefreshS3Client();
    // The open stream still leases the old client, so it is not closed yet.
    verify(oldClient, never()).close();
    assertEquals(stream.readAllBytes().length, 3);

    stream.close();
    verify(oldClient, times(1)).close();
    verify(newClient, never()).close();
  }
}
