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
package org.apache.pinot.plugin.inputformat.json.format;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.pinot.spi.utils.JsonUtils;
import org.testng.annotations.Test;

import static org.apache.pinot.plugin.inputformat.json.format.TextJsonDecimals.MAX_DECIMAL_SCALE;
import static org.testng.Assert.assertEquals;


public class TextJsonDecimalsTest {

  private static Number readFloat(String literal)
      throws Exception {
    // The streaming decoder reads UTF-8 bytes, so use a byte-backed parser like it does.
    try (JsonParser parser = TextJsonDecimals.READER.createParser(literal.getBytes(StandardCharsets.UTF_8))) {
      assertEquals(parser.nextToken(), JsonToken.VALUE_NUMBER_FLOAT, literal);
      return TextJsonDecimals.readFloat(parser);
    }
  }

  /// A scale within ±MAX_DECIMAL_SCALE stays BigDecimal. Beyond it the literal reads as Double: the plain form of
  /// 1e999999999 would have about a billion characters.
  @Test
  public void testScaleBound()
      throws Exception {
    assertEquals(readFloat("1.5"), new BigDecimal("1.5"));
    assertEquals(readFloat("1.23e-10"), new BigDecimal("1.23E-10"));
    assertEquals(readFloat("1E-" + MAX_DECIMAL_SCALE), new BigDecimal("1E-" + MAX_DECIMAL_SCALE));
    assertEquals(readFloat("1E+" + MAX_DECIMAL_SCALE), new BigDecimal("1E+" + MAX_DECIMAL_SCALE));
    assertEquals(readFloat("12.5e-9999"), new BigDecimal("12.5E-9999"));

    assertEquals(readFloat("1E-" + (MAX_DECIMAL_SCALE + 1)), 0.0d);
    assertEquals(readFloat("1E+" + (MAX_DECIMAL_SCALE + 1)), Double.POSITIVE_INFINITY);
    // Fraction digits count toward the scale: 4 - (-9999) = 10003.
    assertEquals(readFloat("1.2345e-9999"), 0.0d);
    assertEquals(readFloat("1e999999999"), Double.POSITIVE_INFINITY);
    assertEquals(readFloat("-1e999999999"), Double.NEGATIVE_INFINITY);
    assertEquals(readFloat("1e-999999999"), 0.0d);
  }

  /// A scale that does not fit in an int cannot be a BigDecimal at all; building one would throw. The exponent is
  /// checked first, so these read as the Double they always were.
  @Test
  public void testExponentBeyondIntRange()
      throws Exception {
    assertEquals(readFloat("1e-2147483649"), 0.0d);
    assertEquals(readFloat("1e2147483649"), Double.POSITIVE_INFINITY);
    assertEquals(readFloat("-1E+2147483649"), Double.NEGATIVE_INFINITY);
    assertEquals(readFloat("-1e-2147483649"), -0.0d);
    assertEquals(readFloat("1.5e-99999999999999999999999999"), 0.0d);
    assertEquals(readFloat("2.5e+99999999999999999999999999"), Double.POSITIVE_INFINITY);
  }

  /// Values nested in objects and arrays go through the registered Number deserializer: without it, databind would
  /// keep 1e-10001 as BigDecimal and throw on 1e-2147483649. Integers keep Jackson's default narrowing.
  @Test
  public void testReaderAppliesBoundToNestedValues()
      throws Exception {
    String json = "{\"i\":1,\"l\":3000000000,\"b\":99999999999999999999,\"f\":1.50,\"x\":1e-10001,"
        + "\"a\":[1e-10001,[1e2147483649,2.5]],\"m\":{\"n\":{\"x\":-1e-2147483649,\"y\":0.1}}}";
    Map<String, Object> map = TextJsonDecimals.READER.forType(JsonUtils.MAP_TYPE_REFERENCE).readValue(json);
    assertEquals(map.get("i"), 1);
    assertEquals(map.get("l"), 3000000000L);
    assertEquals(map.get("b"), new BigInteger("99999999999999999999"));
    assertEquals(map.get("f"), new BigDecimal("1.50"));
    assertEquals(map.get("x"), 0.0d);
    assertEquals(map.get("a"), List.of(0.0d, List.of(Double.POSITIVE_INFINITY, new BigDecimal("2.5"))));
    assertEquals(map.get("m"), Map.of("n", Map.of("x", -0.0d, "y", new BigDecimal("0.1"))));

    // A top-level value read as Object takes the same path.
    assertEquals(TextJsonDecimals.READER.forType(Object.class).readValue("[1e-2147483649]"), List.of(0.0d));
  }
}
