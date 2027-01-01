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
package org.apache.pinot.plugin.inputformat.confluent;

import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.EOFException;
import java.net.ConnectException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import javax.net.ssl.SSLHandshakeException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.pinot.plugin.inputformat.confluent.SchemaRegistryFailureHandler.Failure;
import org.apache.pinot.spi.stream.RetriableDecodeException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class SchemaRegistryFailureHandlerTest {
  private static final String MESSAGE = "Error retrieving Avro value schema for id 400";
  private static final long NOT_FOUND_MAX_WAIT_MS = TimeUnit.SECONDS.toMillis(600);

  private final AtomicLong _nowMs = new AtomicLong(1_000_000);
  private int _registries;

  @DataProvider
  public Object[][] registryUnavailable() {
    return new Object[][]{
        // The connection is closed before an answer, as a load balancer resetting it does
        {new SerializationException(MESSAGE, new SocketException("Unexpected end of file from server"))},
        {new SerializationException(MESSAGE, new ConnectException("Connection refused"))},
        {new SerializationException(MESSAGE, new UnknownHostException("registry"))},
        {new SerializationException(MESSAGE, new SSLHandshakeException("Remote host terminated the handshake"))},
        // HTTP 408, 500, 503, 504 and socket timeouts
        {new TimeoutException(MESSAGE, new RestClientException("Service unavailable", 503, 50301))},
        {new TimeoutException(MESSAGE, new SocketTimeoutException("Read timed out"))},
        // HTTP 502
        {new DisconnectException(MESSAGE, new RestClientException("Bad gateway", 502, 50201))},
        // HTTP 429, mapped without a cause
        {new ThrottlingQuotaExceededException("Too many requests")},
        // HTTP 401 and 403
        {new AuthenticationException(MESSAGE, new RestClientException("Unauthorized", 401, 40101))},
        {new AuthorizationException(MESSAGE, new RestClientException("Forbidden", 403, 40301))},
        // Wrapped again while reading the message
        {new SerializationException("Error deserializing Avro message for id 400",
            new RestClientException("Too many requests", 429, 42901))}
    };
  }

  @Test(dataProvider = "registryUnavailable")
  public void testRegistryUnavailable(RuntimeException failure) {
    assertEquals(SchemaRegistryFailureHandler.classify(failure), Failure.REGISTRY_UNAVAILABLE);
    RuntimeException thrown = newHandler(Map.of()).onFailure(failure, payload(400));
    assertTrue(thrown instanceof RetriableDecodeException, thrown.toString());
    assertSame(thrown.getCause(), failure);
    assertTrue(thrown.getMessage().contains("schema id 400") && thrown.getMessage().contains("topic: testTopic"),
        thrown.getMessage());
  }

  @DataProvider
  public Object[][] messageFailures() {
    RuntimeException cycleStart = new RuntimeException("start");
    RuntimeException cycleEnd = new RuntimeException("end", cycleStart);
    cycleStart.initCause(cycleEnd);
    return new Object[][]{
        // A server error that retrying does not fix
        {new SerializationException(MESSAGE, new RestClientException("Not implemented", 501, 50101))},
        {new SerializationException(MESSAGE, new RestClientException("Invalid schema", 422, 42201))},
        {new SerializationException("Unknown magic byte!")},
        // A malformed message: its IOException is not a network failure
        {new SerializationException("Error deserializing Avro message for id 400", new EOFException())},
        {new IllegalStateException("Malformed data. Length is negative: -1")},
        {cycleStart}
    };
  }

  @Test(dataProvider = "messageFailures")
  public void testMessageFailure(RuntimeException failure) {
    assertEquals(SchemaRegistryFailureHandler.classify(failure), Failure.OTHER);
    assertSame(newHandler(Map.of()).onFailure(failure, payload(400)), failure);
  }

  @Test
  public void testSchemaNotFoundIsRetriedUpToTheLimit() {
    SchemaRegistryFailureHandler handler = newHandler(Map.of());
    RuntimeException notFound = notFound();
    assertEquals(SchemaRegistryFailureHandler.classify(notFound), Failure.SCHEMA_NOT_FOUND);

    assertRetriable(handler.onFailure(notFound, payload(400)));
    _nowMs.addAndGet(NOT_FOUND_MAX_WAIT_MS - 1);
    assertRetriable(handler.onFailure(notFound, payload(400)));
    // Past the limit the message is dropped, and so are the next ones with that schema
    _nowMs.addAndGet(1);
    assertSame(handler.onFailure(notFound, payload(400)), notFound);
    _nowMs.addAndGet(NOT_FOUND_MAX_WAIT_MS);
    assertSame(handler.onFailure(notFound, payload(400)), notFound);
    // Another schema has its own limit
    assertRetriable(handler.onFailure(notFound, payload(401)));
  }

  @Test
  public void testSchemaNotFoundLimitIsSharedAcrossDecoders() {
    String registry = nextRegistry();
    SchemaRegistryFailureHandler first = newHandler(registry, Map.of());
    assertRetriable(first.onFailure(notFound(), payload(400)));
    _nowMs.addAndGet(NOT_FOUND_MAX_WAIT_MS);
    // The decoder of the next consuming segment, or of another table on the same registry, carries on with the run
    assertSame(newHandler(registry, Map.of()).onFailure(notFound(), payload(400)).getClass(),
        SerializationException.class);
    // A decoder of another registry does not
    assertRetriable(newHandler(Map.of()).onFailure(notFound(), payload(400)));
  }

  @Test
  public void testDecodeEndsTheNotFoundRun() {
    SchemaRegistryFailureHandler handler = newHandler(Map.of());
    assertRetriable(handler.onFailure(notFound(), payload(400)));
    _nowMs.addAndGet(NOT_FOUND_MAX_WAIT_MS);
    handler.onDecoded(payload(400));
    // A later "not found" starts a new run
    assertRetriable(handler.onFailure(notFound(), payload(400)));
  }

  @Test
  public void testUnavailableRegistryEndsTheNotFoundRun() {
    SchemaRegistryFailureHandler handler = newHandler(Map.of());
    assertRetriable(handler.onFailure(notFound(), payload(400)));
    _nowMs.addAndGet(NOT_FOUND_MAX_WAIT_MS);
    assertRetriable(handler.onFailure(new TimeoutException(MESSAGE), payload(400)));
    assertRetriable(handler.onFailure(notFound(), payload(400)));
  }

  @Test
  public void testSchemaNotFoundLimitIsConfigurable() {
    RuntimeException notFound = notFound();
    // 0 drops at once
    assertSame(newHandler(Map.of(SchemaRegistryFailureHandler.NOT_FOUND_MAX_WAIT_SECONDS_KEY, "0"))
        .onFailure(notFound, payload(400)), notFound);

    SchemaRegistryFailureHandler handler =
        newHandler(Map.of(SchemaRegistryFailureHandler.NOT_FOUND_MAX_WAIT_SECONDS_KEY, " 30 "));
    assertRetriable(handler.onFailure(notFound, payload(400)));
    _nowMs.addAndGet(TimeUnit.SECONDS.toMillis(30));
    assertSame(handler.onFailure(notFound, payload(400)), notFound);

    expectThrows(IllegalArgumentException.class,
        () -> newHandler(Map.of(SchemaRegistryFailureHandler.NOT_FOUND_MAX_WAIT_SECONDS_KEY, "-1")));
  }

  @Test
  public void testSchemaNotFoundWithoutSchemaIdIsDropped() {
    RuntimeException notFound = notFound();
    assertSame(newHandler(Map.of()).onFailure(notFound, new byte[]{0, 0, 1}), notFound);
  }

  @Test
  public void testSchemaOf() {
    assertEquals(SchemaRegistryFailureHandler.schemaOf(payload(400)), "id 400");
    UUID guid = UUID.randomUUID();
    byte[] guidPayload = ByteBuffer.allocate(20).put((byte) 1).putLong(guid.getMostSignificantBits())
        .putLong(guid.getLeastSignificantBits()).array();
    assertEquals(SchemaRegistryFailureHandler.schemaOf(guidPayload), "guid " + guid);
    assertNull(SchemaRegistryFailureHandler.schemaOf(new byte[]{0, 0, 0, 1}));
    assertNull(SchemaRegistryFailureHandler.schemaOf(new byte[]{0x7F, 0, 0, 0, 1}));
  }

  private SchemaRegistryFailureHandler newHandler(Map<String, String> props) {
    return newHandler(nextRegistry(), props);
  }

  private SchemaRegistryFailureHandler newHandler(String registry, Map<String, String> props) {
    return new SchemaRegistryFailureHandler(registry, "testTopic", props, _nowMs::get);
  }

  /// The "not found" runs are shared by the JVM, so each test reads its own registry
  private String nextRegistry() {
    return "http://registry-" + (++_registries) + "-" + UUID.randomUUID();
  }

  private static RuntimeException notFound() {
    return new SerializationException(MESSAGE, new RestClientException("Schema 400 not found", 404, 40403));
  }

  private static byte[] payload(int schemaId) {
    return ByteBuffer.allocate(8).put((byte) 0).putInt(schemaId).array();
  }

  private static void assertRetriable(RuntimeException thrown) {
    assertTrue(thrown instanceof RetriableDecodeException, thrown.toString());
  }
}
