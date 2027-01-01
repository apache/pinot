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

package org.apache.pinot.common.system.events.publisher;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.pinot.common.system.events.SystemEvent;
import org.apache.pinot.common.system.events.SystemEventEnvelope;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.JsonUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


//for the POC keep it here, later move it to plugins or something if needed.
public class KafkaSystemEventPublisher implements SystemEventPublisher {

  private static final Logger LOGGER = LoggerFactory.getLogger(KafkaSystemEventPublisher.class);

  private static final String BOOTSTRAP_SERVERS = "publisher.bootstrap.servers";
  private static final String TOPIC_NAME = "publisher.topic.name";
  private static final String ACKS = "acks";
  private static final String RETRIES = "retries";
  private static final String LINGER_MS = "linger.ms";
  private static final String BATCH_SIZE = "batch.size";

  private static final String DEFAULT_ACKS = "all";
  private static final int DEFAULT_RETRIES = 3;
  private static final int DEFAULT_LINGER_MS = 5;
  private static final int DEFAULT_BATCH_SIZE = 128;

  private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(10);

  private KafkaProducer<String, String> _producer;
  private String _topicName;


  @Override
  public void init(PinotConfiguration eventPublisherConfiguration) {
    //read and initialize kafka producer configs here, have sensible defaults.
    //configs -> topicName,acks
    String bootstrapServers = eventPublisherConfiguration.getProperty(BOOTSTRAP_SERVERS);
    if (bootstrapServers == null || bootstrapServers.isBlank()) {
      throw new IllegalArgumentException("Kafka bootstrap servers must be configured");
    }

    String topicName = eventPublisherConfiguration.getProperty(TOPIC_NAME);
    _topicName = topicName;
    if (topicName == null || topicName.isBlank()) {
      throw new IllegalArgumentException("Topic name must be configured");
    }

    Properties properties = new Properties();
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    properties.put(ProducerConfig.ACKS_CONFIG,
        eventPublisherConfiguration.getProperty(ACKS, DEFAULT_ACKS));
    properties.put(ProducerConfig.RETRIES_CONFIG,
        eventPublisherConfiguration.getProperty(RETRIES, DEFAULT_RETRIES));
    properties.put(ProducerConfig.LINGER_MS_CONFIG,
        eventPublisherConfiguration.getProperty(LINGER_MS, DEFAULT_LINGER_MS));
    properties.put(ProducerConfig.BATCH_SIZE_CONFIG,
        eventPublisherConfiguration.getProperty(BATCH_SIZE, DEFAULT_BATCH_SIZE));

    _producer = new KafkaProducer<>(properties);

    LOGGER.info("Initialized Kafka system event publisher for topic: {}", _topicName);
  }

  @Override
  public void publishEvent(SystemEvent event) {
    //publish an event to kafka
    //the producer pushes an event to kafka.
    if (_producer == null) {
      throw new IllegalStateException("Kafka publisher has not been initialized");
    }

    try {
      String payload = JsonUtils.objectToString(toKafkaRecord(event));
      ProducerRecord<String, String> record =
          new ProducerRecord<>(_topicName, payload);
      _producer.send(record, (metadata, exception) -> {
        if (exception != null) {
          LOGGER.error("Failed to publish system event to Kafka topic: {}", _topicName, exception);
        }
      });
    } catch (Exception e) {
      LOGGER.error("Failed to serialize or submit system event to Kafka", e);
      throw new RuntimeException("Failed to publish system event", e);
    }
  }

  @Override
  public void close() {
    //drain the queue in a bounded timeframe before shutting it down.
    if (_producer != null) {
      try {
        _producer.flush();
      } finally {
        _producer.close(SHUTDOWN_TIMEOUT);
        _producer = null;
      }
      LOGGER.info("Closed Kafka system event publisher for topic: {}", _topicName);
    }
  }

  private Map<String, Object> toKafkaRecord(SystemEvent event) {
    Map<String, Object> record = new HashMap<>();

    SystemEventEnvelope envelope = event.getEventEnvelope();
    record.put("eventId", envelope.getEventId());
    record.put("eventTimestamp", envelope.getTimestamp());
    record.put("eventType", envelope.getEventType());
    record.put("schemaVersion", envelope.getSchemaVersion());

    record.putAll(event.getPromotedAttributes());

    record.put("attributes", event.getAttributes());

    return record;
  }
}
