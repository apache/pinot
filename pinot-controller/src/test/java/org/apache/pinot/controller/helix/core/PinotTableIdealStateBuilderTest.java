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
package org.apache.pinot.controller.helix.core;

import java.util.List;
import java.util.Map;
import org.apache.pinot.spi.stream.StreamConfig;
import org.testng.annotations.Test;

import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests stream metadata retrieval during real-time table setup.
public class PinotTableIdealStateBuilderTest {
  @Test
  public void testMissingConsumerFactoryIsReported() {
    String tableName = "test_REALTIME";
    String topicName = "pinot-test";
    String factoryClass = "org.apache.pinot.plugin.stream.kafka40.MissingKafkaConsumerFactory";
    StreamConfig streamConfig = new StreamConfig(tableName, Map.of(
        "streamType", "kafka",
        "stream.kafka.topic.name", topicName,
        "stream.kafka.consumer.factory.class.name", factoryClass,
        "stream.kafka.decoder.class.name", "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder"));

    RuntimeException failure = expectThrows(RuntimeException.class,
        () -> PinotTableIdealStateBuilder.getStreamMetadataList(List.of(streamConfig), List.of(), List.of(), false));
    String message = failure.getMessage();
    assertNotNull(message, "The table creation API returns this message to the caller");
    assertTrue(message.contains(tableName), message);
    assertTrue(message.contains(topicName), message);
    assertTrue(message.contains(factoryClass), message);
    assertTrue(failure.getCause() instanceof ClassNotFoundException, failure.toString());
  }
}
