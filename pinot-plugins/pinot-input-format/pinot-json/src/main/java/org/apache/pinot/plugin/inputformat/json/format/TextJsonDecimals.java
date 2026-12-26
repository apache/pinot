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
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.deser.std.NumberDeserializers;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.module.SimpleModule;
import java.io.IOException;
import java.math.BigDecimal;
import org.apache.pinot.spi.utils.JsonUtils;


/// Reads floating literals of **text** JSON (UTF-8 JSON and the text body of PostgreSQL jsonb) as `BigDecimal`, so
/// decimal precision survives ingestion. Binary formats (Smile, CBOR) do not use this class: their decimals are
/// native values, and a native `BigDecimal` passes through unchanged.
///
/// A literal such as `1e999999999` is short as text, but its plain form (`toPlainString()`, used for `STRING`
/// columns) has about a billion characters, and `1e-2147483649` has a scale that does not fit in an `int`, so
/// `BigDecimal` cannot represent it at all. A literal whose scale would be beyond ±[#MAX_DECIMAL_SCALE] therefore
/// reads as a `Double`. Jackson limits a number to 1000 characters by default, so every such literal is outside the
/// `double` range and gets the value it had before text JSON floats were read as `BigDecimal`: an infinity or a
/// zero.
///
/// The fallback applies to top-level values ([#readFloat], used by the streaming decode path) and to values nested
/// in arrays and objects ([#READER], used by the map decode path and the batch record reader).
///
/// Thread-safe: the class is stateless and [#READER] is immutable.
public final class TextJsonDecimals {
  /// Largest absolute `BigDecimal` scale kept as `BigDecimal`; see the class Javadoc.
  public static final int MAX_DECIMAL_SCALE = 10_000;

  /// Text JSON reader that reads floating literals through [#readFloat], at any nesting depth. Integers keep
  /// Jackson's default `Integer` / `Long` / `BigInteger` narrowing.
  public static final ObjectReader READER = JsonUtils.newObjectMapperWithJavaTime()
      .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
      .registerModule(
          new SimpleModule("TextJsonDecimals").addDeserializer(Number.class, new TextNumberDeserializer()))
      .reader();

  private TextJsonDecimals() {
  }

  /// Reads the `VALUE_NUMBER_FLOAT` token at the parser's current position: a `BigDecimal`, or a `Double` when its
  /// scale would be beyond ±[#MAX_DECIMAL_SCALE].
  ///
  /// The exponent is checked on the token text before the `BigDecimal` is built, because building it throws when
  /// the scale does not fit in an `int`. Scanning the parser's own character buffer allocates nothing.
  public static Number readFloat(JsonParser parser)
      throws IOException {
    char[] text = parser.getTextCharacters();
    int offset = parser.getTextOffset();
    int length = parser.getTextLength();
    int end = offset + length;
    for (int i = offset; i < end; i++) {
      char c = text[i];
      if (c == 'e' || c == 'E') {
        // The scale is the number of fraction digits minus the exponent, and the token has at most `length`
        // fraction digits. Past this bound the scale is out of range whatever the fraction is.
        if (exponentMagnitudeExceeds(text, i + 1, end, MAX_DECIMAL_SCALE + length)) {
          return parser.getDoubleValue();
        }
        break;
      }
    }
    BigDecimal decimal = parser.getDecimalValue();
    int scale = decimal.scale();
    return scale > MAX_DECIMAL_SCALE || scale < -MAX_DECIMAL_SCALE ? decimal.doubleValue() : decimal;
  }

  /// Whether the exponent in `text[start, end)` (an optional sign, then digits) has a magnitude above `limit`. Stops
  /// as soon as it does, so an exponent of any length cannot overflow.
  private static boolean exponentMagnitudeExceeds(char[] text, int start, int end, long limit) {
    int i = start;
    if (i < end && (text[i] == '+' || text[i] == '-')) {
      i++;
    }
    long magnitude = 0;
    for (; i < end; i++) {
      magnitude = magnitude * 10 + (text[i] - '0');
      if (magnitude > limit) {
        return true;
      }
    }
    return false;
  }

  /// Untyped (`Object`) values inside maps and lists use the registered `Number` deserializer for every number
  /// token, so registering this one routes nested floats through [#readFloat].
  private static final class TextNumberDeserializer extends StdDeserializer<Number> {
    TextNumberDeserializer() {
      super(Number.class);
    }

    @Override
    public Number deserialize(JsonParser parser, DeserializationContext context)
        throws IOException {
      JsonToken token = parser.currentToken();
      if (token == JsonToken.VALUE_NUMBER_FLOAT) {
        return readFloat(parser);
      }
      if (token == JsonToken.VALUE_NUMBER_INT) {
        return parser.getNumberValue();
      }
      // Not reached from untyped values; keep Jackson's handling (e.g. numeric strings) for a `Number` property.
      return (Number) NumberDeserializers.NumberDeserializer.instance.deserialize(parser, context);
    }
  }
}
