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
package org.apache.pinot.plugin.inputformat.json;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.cbor.CBORFactory;
import com.fasterxml.jackson.dataformat.cbor.CBORGenerator;
import com.fasterxml.jackson.dataformat.smile.SmileFactory;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.stream.StreamMessageDecoder;
import org.apache.pinot.spi.utils.BigDecimalUtils;
import org.apache.pinot.spi.utils.PinotDataType;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// End-to-end coverage of [JSONMessageDecoder] decoding each configured / auto-detected payload format
/// through the shared [JSONRecordExtractor] into a [GenericRow].
public class JSONMessageDecoderBinaryTest {

  private static final Set<String> RICH_FIELDS = Set.of("name", "count", "ratio");
  private static final Set<String> SINGLE_FIELD = Set.of("a");

  /// AUTO is opt-in, so detection tests must ask for it explicitly.
  private static final Map<String, String> AUTO = Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "AUTO");

  private static byte[] smile(Map<String, Object> value)
      throws Exception {
    return new ObjectMapper(new SmileFactory()).writeValueAsBytes(value);
  }

  private static byte[] cbor(Map<String, Object> value)
      throws Exception {
    CBORFactory factory = new CBORFactory();
    factory.enable(CBORGenerator.Feature.WRITE_TYPE_HEADER);
    return new ObjectMapper(factory).writeValueAsBytes(value);
  }

  private static byte[] bytes(int... values) {
    byte[] result = new byte[values.length];
    for (int i = 0; i < values.length; i++) {
      result[i] = (byte) values[i];
    }
    return result;
  }

  // Explicit UTF-8 so fixtures do not depend on the platform default charset.
  private static final byte[] TEXT_DOC =
      "{\"name\":\"pinot\",\"count\":7,\"ratio\":2.5}".getBytes(StandardCharsets.UTF_8);

  // Hand-built {"a": 1} fixtures matching the parser unit tests.
  // SQLite: object(size 4){ text("a"), int("1") }.
  private static final byte[] SQLITE_A1 = bytes(0x4C, 0x17, 0x61, 0x13, 0x31);
  // PostgreSQL jsonb_send framing: version byte 1 followed by the text JSON body.
  private static final byte[] POSTGRES_A1 =
      bytes(0x01, '{', '"', 'a', '"', ':', '1', '}');

  private GenericRow decode(Map<String, String> props, Set<String> fields, byte[] payload)
      throws Exception {
    JSONMessageDecoder decoder = new JSONMessageDecoder();
    decoder.init(props, fields, "topic");
    return decoder.decode(payload, new GenericRow());
  }

  private void assertRich(GenericRow row) {
    assertEquals(row.getValue("name"), "pinot");
    assertEquals(row.getValue("count"), 7);
    // Text JSON / PostgreSQL jsonb use BigDecimal; Smile / CBOR keep native Double.
    assertEquals(((Number) row.getValue("ratio")).doubleValue(), 2.5);
  }

  private Map<String, Object> richDoc() {
    return Map.of("name", "pinot", "count", 7, "ratio", 2.5);
  }

  /// An unset jsonFormat means TEXT -- the decoder's historical behavior, with no detection at all.
  @Test
  public void testUnsetFormatIsText()
      throws Exception {
    GenericRow row = decode(Map.of(), RICH_FIELDS, TEXT_DOC);
    assertEquals(row.getValue("name"), "pinot");
    assertEquals(row.getValue("count"), 7);
    // The default extractor preserves decimal precision on text JSON, so the decimal parses as BigDecimal.
    assertEquals(row.getValue("ratio"), new BigDecimal("2.5"));
  }

  /// The direct streaming path materializes top-level scalars straight off the parser; guard the binary-only
  /// scalar shapes (Float must not upcast to Double, byte[] must pass through) at the decoder level, with and
  /// without a field selection.
  @Test
  public void testDirectDecodePreservesBinaryScalars()
      throws Exception {
    Map<String, Object> doc = Map.of("f", 1.5f, "bin", new byte[]{1, 2, 3});
    for (byte[] payload : List.of(smile(doc), cbor(doc))) {
      for (Set<String> fields : Arrays.asList(null, Set.of("f", "bin"))) {
        GenericRow row = decode(AUTO, fields, payload);
        assertTrue(row.getValue("f") instanceof Float, "expected Float, got " + row.getValue("f").getClass());
        assertEquals(row.getValue("f"), 1.5f);
        assertEquals((byte[]) row.getValue("bin"), new byte[]{1, 2, 3});
      }
    }
  }

  /// Smile and CBOR carry decimals natively, so a native `BigDecimal` keeps its exact value, including a scale
  /// (10001) that text JSON reads as `Double`; it still fits Pinot's serialized BIG_DECIMAL form. Covers the
  /// top level, an array and an object, through the streaming path (default extractor) and the map path (an
  /// extractor subclass), then the conversion to SV and MV BIG_DECIMAL columns.
  @Test
  public void testBinaryFormatsKeepNativeDecimals()
      throws Exception {
    BigDecimal decimal = new BigDecimal("1E-10001");
    Map<String, Object> doc = Map.of("v", decimal, "a", List.of(decimal), "m", Map.of("x", decimal));
    Map<String, byte[]> payloads = Map.of("SMILE", smile(doc), "CBOR", cbor(doc));
    for (Map.Entry<String, byte[]> entry : payloads.entrySet()) {
      for (String extractor : List.of(JSONRecordExtractor.class.getName(),
          JSONMessageDecoderTest.MapPathRecordExtractor.class.getName())) {
        Map<String, String> props = Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, entry.getKey(),
            StreamMessageDecoder.RECORD_EXTRACTOR_CONFIG_KEY, extractor);
        GenericRow row = decode(props, Set.of("v", "a", "m"), entry.getValue());
        String context = entry.getKey() + " via " + extractor;
        assertEquals(row.getValue("v"), decimal, context);
        assertEquals(row.getValue("a"), new Object[]{decimal}, context);
        assertEquals(row.getValue("m"), Map.of("x", decimal), context);

        BigDecimal singleValue = (BigDecimal) PinotDataType.BIG_DECIMAL.convert(row.getValue("v"),
            PinotDataType.BIG_DECIMAL);
        assertEquals(BigDecimalUtils.deserialize(BigDecimalUtils.serialize(singleValue)), decimal, context);
        assertEquals(PinotDataType.BIG_DECIMAL_ARRAY.convert(row.getValue("a"), PinotDataType.BIG_DECIMAL_ARRAY),
            new BigDecimal[]{decimal}, context);
      }
    }
  }

  /// An unset jsonFormat must not silently auto-detect binary payloads: those streams keep failing as they did
  /// before this feature existed, rather than being decoded (or worse, ingested as a partial row).
  @Test
  public void testUnsetFormatDoesNotAutoDetectBinary()
      throws Exception {
    assertThrows(RuntimeException.class, () -> decode(Map.of(), SINGLE_FIELD, SQLITE_A1));
    assertThrows(RuntimeException.class, () -> decode(Map.of(), SINGLE_FIELD, POSTGRES_A1));
    assertThrows(RuntimeException.class, () -> decode(Map.of(), RICH_FIELDS, smile(richDoc())));
    assertThrows(RuntimeException.class, () -> decode(Map.of(), RICH_FIELDS, cbor(richDoc())));
    // A lone 0x0C is a validly-exact empty SQLite object, but must not become an empty row on a text stream.
    assertThrows(RuntimeException.class, () -> decode(Map.of(), SINGLE_FIELD, bytes(0x0C)));
  }

  @Test
  public void testConfiguredSmile()
      throws Exception {
    assertRich(decode(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "SMILE"), RICH_FIELDS, smile(richDoc())));
  }

  @Test
  public void testConfiguredCbor()
      throws Exception {
    assertRich(decode(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "CBOR"), RICH_FIELDS, cbor(richDoc())));
  }

  @Test
  public void testConfiguredSqlite()
      throws Exception {
    GenericRow row = decode(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "SQLITE_JSONB"), SINGLE_FIELD,
        SQLITE_A1);
    assertEquals(row.getValue("a"), 1);
  }

  @Test
  public void testConfiguredPostgres()
      throws Exception {
    GenericRow row = decode(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "POSTGRES_JSONB"), SINGLE_FIELD,
        POSTGRES_A1);
    assertEquals(row.getValue("a"), 1);
  }

  @Test
  public void testAutoDetectsSmile()
      throws Exception {
    assertRich(decode(AUTO, RICH_FIELDS, smile(richDoc())));
  }

  @Test
  public void testAutoDetectsCbor()
      throws Exception {
    assertRich(decode(AUTO, RICH_FIELDS, cbor(richDoc())));
  }

  @Test
  public void testAutoDetectsSqlite()
      throws Exception {
    assertEquals(decode(AUTO, SINGLE_FIELD, SQLITE_A1).getValue("a"), 1);
  }

  @Test
  public void testAutoDetectsPostgres()
      throws Exception {
    assertEquals(decode(AUTO, SINGLE_FIELD, POSTGRES_A1).getValue("a"), 1);
  }

  @Test
  public void testAutoStillDecodesText()
      throws Exception {
    GenericRow row = decode(AUTO, RICH_FIELDS, TEXT_DOC);
    assertRich(row);
    assertEquals(row.getValue("ratio"), new BigDecimal("2.5"));
  }

  @Test
  public void testMalformedPayloadIsWrappedInRuntimeException() {
    // A stream decoder routinely meets corrupt messages; decode() must surface them as a RuntimeException
    // rather than leaking the parser's own exception type.
    byte[] badSmile = bytes(0x3A, 0x29, 0x0A, 0x04, 0xFF, 0xFF, 0xFF);
    assertThrows(RuntimeException.class,
        () -> decode(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "SMILE"), RICH_FIELDS, badSmile));
    // Same via AUTO, which detects Smile from the header and then fails to parse the body.
    assertThrows(RuntimeException.class, () -> decode(AUTO, RICH_FIELDS, badSmile));
    // Truncated SQLite object.
    assertThrows(RuntimeException.class,
        () -> decode(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "SQLITE_JSONB"), SINGLE_FIELD,
            bytes(0x5C, 0x17)));
  }

  @Test
  public void testSqliteTrailingBytesAreRejectedRatherThanIngestedAsAPartialRow() {
    // A SQLite JSONB payload whose top-level element declares a short size (here an empty object) used to
    // decode to an empty row, silently discarding the trailing "a": 1. Detection no longer claims it (the
    // declared size does not fill the payload) and the parser rejects it outright; either way the message
    // must fail rather than yield a partial row.
    byte[] shortObjectThenData = bytes(0x0C, 0x17, 0x61, 0x13, 0x31);
    assertThrows(RuntimeException.class, () -> decode(AUTO, SINGLE_FIELD, shortObjectThenData));
    assertThrows(RuntimeException.class,
        () -> decode(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "SQLITE_JSONB"), SINGLE_FIELD,
            shortObjectThenData));
  }

  @Test
  public void testUnsupportedFormatIsRejectedAtInit() {
    JSONMessageDecoder decoder = new JSONMessageDecoder();
    assertThrows(IllegalArgumentException.class,
        () -> decoder.init(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "bson"), SINGLE_FIELD, "topic"));
  }

  @Test
  public void testDecodeFailureMessageIsBoundedAndCharsetSafe()
      throws Exception {
    // A malformed *text* payload keeps its readable rendering ...
    String message = decodeFailureMessage(Map.of(), "{\"name\":".getBytes(StandardCharsets.UTF_8));
    assertTrue(message.contains("8 bytes: {\"name\":"), message);

    // ... including non-ASCII UTF-8, since bytes >= 0x80 are not control characters ...
    message = decodeFailureMessage(Map.of(), "{\"n\":\"café\"".getBytes(StandardCharsets.UTF_8));
    assertTrue(message.contains("{\"n\":\"café\""), message);

    // ... while a malformed *binary* payload is hex-encoded rather than dumped as mojibake.
    byte[] badSmile = bytes(0x3A, 0x29, 0x0A, 0x04, 0xFF, 0xFF, 0xFF);
    message = decodeFailureMessage(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "SMILE"), badSmile);
    assertTrue(message.contains("7 bytes: 0x3a290a04ffffff"), message);

    // ... an oversized text payload is truncated to the 512-byte window instead of echoed in full ...
    byte[] hugeText = new byte[8192];
    Arrays.fill(hugeText, (byte) 'x');
    message = decodeFailureMessage(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "TEXT"), hugeText);
    assertTrue(message.contains("8192 bytes: "), message);
    assertTrue(message.contains("...(truncated)"), message);
    assertEquals(preview(message), "x".repeat(512));

    // ... and an oversized binary payload is capped at 128 hex-rendered bytes (256 characters).
    byte[] hugeBinary = new byte[8192];
    Arrays.fill(hugeBinary, (byte) 0x01);
    hugeBinary[0] = 0x3A;
    hugeBinary[1] = 0x29;
    hugeBinary[2] = 0x0A;
    message = decodeFailureMessage(Map.of(JSONMessageDecoder.JSON_FORMAT_CONFIG_KEY, "SMILE"), hugeBinary);
    assertTrue(message.contains("8192 bytes: 0x3a290a01"), message);
    assertTrue(message.contains("...(truncated)"), message);
    // "0x" prefix + 128 rendered bytes at two hex characters each.
    assertEquals(preview(message).length(), 2 + 2 * 128, message);
  }

  /// The rendered payload window of a decode-failure message: what sits between "<n> bytes: " and the
  /// truncation marker. Isolates the assertion from the message's surrounding prose.
  private static String preview(String message) {
    int start = message.indexOf("bytes: ") + "bytes: ".length();
    int end = message.indexOf("...(truncated)");
    return message.substring(start, end < 0 ? message.length() : end);
  }

  /// Decodes an intentionally malformed payload and returns the resulting exception message.
  private String decodeFailureMessage(Map<String, String> props, byte[] payload)
      throws Exception {
    try {
      decode(props, SINGLE_FIELD, payload);
      throw new AssertionError("expected decode to fail");
    } catch (RuntimeException e) {
      return e.getMessage();
    }
  }
}
