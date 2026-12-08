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
package org.apache.pinot.plugin.inputformat.avro;

import java.io.ByteArrayOutputStream;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.testng.annotations.Test;

import static org.apache.pinot.plugin.inputformat.avro.AvroRecordExtractorConfig.EXTRACT_RAW_TIME_VALUES;
import static org.apache.pinot.spi.stream.StreamMessageDecoder.RECORD_EXTRACTOR_CONFIG_CONFIG_KEY;
import static org.apache.pinot.spi.stream.StreamMessageDecoder.RECORD_EXTRACTOR_CONFIG_KEY;
import static org.testng.Assert.assertEquals;


/// Tests decoding through explicitly configured Avro extractor classes.
public class KafkaAvroMessageDecoderTest {
  @Test
  public void testDecodeWithConfiguredExtractorAndConfig()
      throws Exception {
    Path schemaFile = Files.createTempFile("kafka-avro-schema", ".avsc");
    try {
      Files.writeString(schemaFile, """
          {"type":"record","name":"Event","fields":[{"name":"day","type":{"type":"int","logicalType":"date"}}]}
          """);
      URL schemaUrl = schemaFile.toUri().toURL();
      KafkaAvroMessageDecoder decoder = new KafkaAvroMessageDecoder() {
        @Override
        protected URL makeRandomUrl(String reference) {
          return schemaUrl;
        }
      };
      UUID schemaId = UUID.randomUUID();
      decoder.init(Map.of(
          "schema.registry.rest.url", schemaUrl.toString(),
          RECORD_EXTRACTOR_CONFIG_KEY, AvroRecordExtractor.class.getName(),
          RECORD_EXTRACTOR_CONFIG_CONFIG_KEY, AvroRecordExtractorConfig.class.getName(),
          EXTRACT_RAW_TIME_VALUES, "true"), Set.of("day"), schemaId.toString());

      ByteArrayOutputStream payload = new ByteArrayOutputStream();
      // The Kafka Avro header stores a magic byte followed by a 16-byte schema ID.
      payload.write(ByteBuffer.allocate(17).put((byte) 0).putLong(schemaId.getMostSignificantBits())
          .putLong(schemaId.getLeastSignificantBits()).array());
      BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(payload, null);
      encoder.writeInt(42);
      encoder.flush();

      GenericRow row = decoder.decode(payload.toByteArray(), new GenericRow());
      assertEquals(row.getValue("day"), 42);
    } finally {
      Files.deleteIfExists(schemaFile);
    }
  }
}
