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
package org.apache.pinot.plugin.inputformat.protobuf;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.pinot.plugin.inputformat.confluent.SchemaRegistryFailureHandler;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.stream.RetriableDecodeException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.expectThrows;


/// Checks that [KafkaConfluentSchemaRegistryProtoBufMessageDecoder] throws [RetriableDecodeException] while the schema
/// registry is unavailable or does not know the schema yet. The classification itself is tested in the
/// pinot-confluent-common module.
public class KafkaConfluentSchemaRegistryProtoBufMessageDecoderRegistryFailureTest {
  private static final String TOPIC = "testTopic";
  private static final int SCHEMA_ID = 400;

  private HttpServer _registry;
  private volatile int _registryStatus;
  private volatile String _registryBody;

  @BeforeClass
  public void setUp()
      throws IOException {
    _registry = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    _registry.createContext("/", exchange -> {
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
  public void testRegistryUnavailableIsRetriable()
      throws Exception {
    _registryStatus = 503;
    _registryBody = "{\"error_code\":50301,\"message\":\"Service unavailable\"}";
    KafkaConfluentSchemaRegistryProtoBufMessageDecoder decoder = createDecoder(Map.of());
    byte[] payload = payload();
    expectThrows(RetriableDecodeException.class, () -> decoder.decode(payload, 0, payload.length, new GenericRow()));
  }

  @Test
  public void testUnknownSchemaIsRetriedUnlessDisabled()
      throws Exception {
    _registryStatus = 404;
    _registryBody = "{\"error_code\":40403,\"message\":\"Schema 400 not found\"}";
    byte[] payload = payload();
    KafkaConfluentSchemaRegistryProtoBufMessageDecoder decoder = createDecoder(Map.of());
    expectThrows(RetriableDecodeException.class, () -> decoder.decode(payload, 0, payload.length, new GenericRow()));
    KafkaConfluentSchemaRegistryProtoBufMessageDecoder dropping =
        createDecoder(Map.of(SchemaRegistryFailureHandler.NOT_FOUND_MAX_WAIT_SECONDS_KEY, "0"));
    RuntimeException dropped =
        expectThrows(RuntimeException.class, () -> dropping.decode(payload, 0, payload.length, new GenericRow()));
    assertFalse(dropped instanceof RetriableDecodeException, dropped.toString());
  }

  /// A distinct registry URL per decoder, since "not found" runs are shared by the JVM per registry URL
  private KafkaConfluentSchemaRegistryProtoBufMessageDecoder createDecoder(Map<String, String> extraProps)
      throws Exception {
    Map<String, String> props = new HashMap<>(extraProps);
    props.put("schema.registry.rest.url",
        "http://localhost:" + _registry.getAddress().getPort() + "/" + UUID.randomUUID());
    // No retries inside the registry client, which would only slow the test down
    props.put("max.retries", "0");
    KafkaConfluentSchemaRegistryProtoBufMessageDecoder decoder =
        new KafkaConfluentSchemaRegistryProtoBufMessageDecoder();
    decoder.init(props, Set.of("name"), TOPIC);
    return decoder;
  }

  /// Magic byte 0, the 4-byte schema id, then a body the registry failure stops the decoder from reading
  private static byte[] payload() {
    return ByteBuffer.allocate(16).put((byte) 0).putInt(SCHEMA_ID).array();
  }
}
