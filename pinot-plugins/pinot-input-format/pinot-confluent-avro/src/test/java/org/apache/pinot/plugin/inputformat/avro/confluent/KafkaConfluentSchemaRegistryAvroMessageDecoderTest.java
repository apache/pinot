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
package org.apache.pinot.plugin.inputformat.avro.confluent;

import com.sun.net.httpserver.HttpServer;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.pinot.plugin.inputformat.confluent.SchemaRegistryFailureHandler;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.stream.RetriableDecodeException;
import org.apache.pinot.spi.utils.JsonUtils;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Runs [KafkaConfluentSchemaRegistryAvroMessageDecoder] against a fake schema registry, to check which registry
/// failures make it throw [RetriableDecodeException] and which drop the message.
public class KafkaConfluentSchemaRegistryAvroMessageDecoderTest {
  private static final String TOPIC = "testTopic";
  private static final int SCHEMA_ID = 400;
  private static final Schema AVRO_SCHEMA = new Schema.Parser().parse(
      "{\"type\":\"record\",\"name\":\"Person\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"}]}");

  private HttpServer _registry;
  private volatile int _registryStatus;
  private volatile String _registryBody;
  private final AtomicInteger _registryRequests = new AtomicInteger();

  @BeforeClass
  public void setUp()
      throws IOException {
    _registry = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    _registry.createContext("/", exchange -> {
      _registryRequests.incrementAndGet();
      byte[] body = _registryBody.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().add("Content-Type", "application/vnd.schemaregistry.v1+json");
      exchange.sendResponseHeaders(_registryStatus, body.length);
      try (OutputStream outputStream = exchange.getResponseBody()) {
        outputStream.write(body);
      }
    });
    _registry.start();
  }

  @AfterClass
  public void tearDown() {
    _registry.stop(0);
  }

  @Test
  public void testRegistryServerErrorIsRetriedUntilItRecovers()
      throws Exception {
    respondWith(503, "{\"error_code\":50301,\"message\":\"Service unavailable\"}");
    KafkaConfluentSchemaRegistryAvroMessageDecoder decoder = createDecoder(registryUrl(), Map.of());
    byte[] payload = encode("Alice");
    // A failure is not cached: every attempt asks the registry again
    for (int attempt = 1; attempt <= 2; attempt++) {
      int requestsBefore = _registryRequests.get();
      expectThrows(RetriableDecodeException.class, () -> decoder.decode(payload, 0, payload.length, new GenericRow()));
      assertTrue(_registryRequests.get() > requestsBefore);
    }
    respondWithSchema();
    assertEquals(decoder.decode(payload, 0, payload.length, new GenericRow()).getValue("name"), "Alice");
  }

  @Test
  public void testRegistryThrottlingAndCredentialFailuresAreRetriable()
      throws Exception {
    byte[] payload = encode("Alice");
    for (int status : new int[]{429, 401, 403}) {
      respondWith(status, "{\"error_code\":" + status + "01,\"message\":\"Rejected\"}");
      KafkaConfluentSchemaRegistryAvroMessageDecoder decoder = createDecoder(registryUrl(), Map.of());
      expectThrows(RetriableDecodeException.class, () -> decoder.decode(payload, 0, payload.length, new GenericRow()));
    }
  }

  @Test
  public void testConnectionClosedWithoutAnswerIsRetriable()
      throws Exception {
    // Reads the request, then closes the connection without answering, as a resetting load balancer does
    try (ServerSocket serverSocket = new ServerSocket(0)) {
      Thread server = new Thread(() -> {
        while (!serverSocket.isClosed()) {
          try (Socket socket = serverSocket.accept()) {
            BufferedReader reader =
                new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            String line;
            do {
              line = reader.readLine();
            } while (line != null && !line.isEmpty());
          } catch (IOException e) {
            // Closed
          }
        }
      });
      server.setDaemon(true);
      server.start();
      KafkaConfluentSchemaRegistryAvroMessageDecoder decoder =
          createDecoder("http://localhost:" + serverSocket.getLocalPort(), Map.of());
      byte[] payload = encode("Alice");
      RetriableDecodeException e = expectThrows(RetriableDecodeException.class,
          () -> decoder.decode(payload, 0, payload.length, new GenericRow()));
      assertTrue(e.getMessage().contains("schema id " + SCHEMA_ID) && e.getMessage().contains(TOPIC), e.getMessage());
    }
  }

  @Test
  public void testUnreachableRegistryIsRetriable()
      throws Exception {
    int closedPort;
    try (ServerSocket serverSocket = new ServerSocket(0)) {
      closedPort = serverSocket.getLocalPort();
    }
    KafkaConfluentSchemaRegistryAvroMessageDecoder decoder =
        createDecoder("http://localhost:" + closedPort, Map.of());
    byte[] payload = encode("Alice");
    expectThrows(RetriableDecodeException.class, () -> decoder.decode(payload, 0, payload.length, new GenericRow()));
  }

  @Test
  public void testUnknownSchemaIsRetriedUnlessDisabled()
      throws Exception {
    respondWith(404, "{\"error_code\":40403,\"message\":\"Schema 400 not found\"}");
    byte[] payload = encode("Alice");
    KafkaConfluentSchemaRegistryAvroMessageDecoder decoder = createDecoder(registryUrl(), Map.of());
    RetriableDecodeException e = expectThrows(RetriableDecodeException.class,
        () -> decoder.decode(payload, 0, payload.length, new GenericRow()));
    assertTrue(e.getMessage().contains(SchemaRegistryFailureHandler.NOT_FOUND_MAX_WAIT_SECONDS_KEY), e.getMessage());

    KafkaConfluentSchemaRegistryAvroMessageDecoder dropping = createDecoder(registryUrl(),
        Map.of(SchemaRegistryFailureHandler.NOT_FOUND_MAX_WAIT_SECONDS_KEY, "0"));
    RuntimeException dropped =
        expectThrows(RuntimeException.class, () -> dropping.decode(payload, 0, payload.length, new GenericRow()));
    assertFalse(dropped instanceof RetriableDecodeException, dropped.toString());
  }

  @Test
  public void testMalformedPayloadIsNotRetriable()
      throws Exception {
    respondWithSchema();
    KafkaConfluentSchemaRegistryAvroMessageDecoder decoder = createDecoder(registryUrl(), Map.of());
    byte[] payload = encode("Alice");
    assertEquals(decoder.decode(payload, 0, payload.length, new GenericRow()).getValue("name"), "Alice");
    // The schema resolves, but the record is cut short
    byte[] truncatedPayload = Arrays.copyOf(payload, payload.length - 3);
    RuntimeException e = expectThrows(RuntimeException.class,
        () -> decoder.decode(truncatedPayload, 0, truncatedPayload.length, new GenericRow()));
    assertFalse(e instanceof RetriableDecodeException, e.toString());
  }

  @Test
  public void testUnknownMagicByteIsNotRetriable()
      throws Exception {
    KafkaConfluentSchemaRegistryAvroMessageDecoder decoder = createDecoder(registryUrl(), Map.of());
    byte[] payload = encode("Alice");
    // Neither 0 nor 1, the magic bytes of the two schema id formats
    payload[0] = 0x7F;
    try {
      // Dropped either way: older Confluent clients report it so that the decoder returns null
      assertNull(decoder.decode(payload, 0, payload.length, new GenericRow()));
    } catch (RuntimeException e) {
      assertFalse(e instanceof RetriableDecodeException, e.toString());
    }
  }

  private void respondWith(int status, String body) {
    _registryStatus = status;
    _registryBody = body;
  }

  private void respondWithSchema()
      throws IOException {
    respondWith(200, JsonUtils.objectToString(Map.of("schema", AVRO_SCHEMA.toString())));
  }

  /// A distinct URL per decoder, since "not found" runs are shared by the JVM per registry URL
  private String registryUrl() {
    return "http://localhost:" + _registry.getAddress().getPort() + "/" + UUID.randomUUID();
  }

  private static KafkaConfluentSchemaRegistryAvroMessageDecoder createDecoder(String registryUrl,
      Map<String, String> extraProps)
      throws Exception {
    Map<String, String> props = new HashMap<>(extraProps);
    props.put("schema.registry.rest.url", registryUrl);
    // No retries inside the registry client, which would only slow the test down
    props.put("max.retries", "0");
    KafkaConfluentSchemaRegistryAvroMessageDecoder decoder = new KafkaConfluentSchemaRegistryAvroMessageDecoder();
    decoder.init(props, Set.of("name"), TOPIC);
    return decoder;
  }

  /// Encodes a record in the Confluent wire format: magic byte 0, the 4-byte schema id, then the Avro binary.
  private static byte[] encode(String name)
      throws IOException {
    GenericRecord record = new GenericData.Record(AVRO_SCHEMA);
    record.put("name", name);
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    outputStream.write(0);
    outputStream.write(ByteBuffer.allocate(4).putInt(SCHEMA_ID).array());
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(outputStream, null);
    new GenericDatumWriter<GenericRecord>(AVRO_SCHEMA).write(record, encoder);
    encoder.flush();
    return outputStream.toByteArray();
  }
}
