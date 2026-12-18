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


/// Parses UTF-8 text JSON, the historical [org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder]
/// format. Floating literals are `BigDecimal` so high-precision decimals survive ingestion; this is
/// always on because it is the correct behavior for decimal text, not an opt-in. See [TextJsonDecimals] for the
/// `Double` fallback of literals with an extreme exponent.
class TextJsonPayloadParser extends JacksonPayloadParser {

  TextJsonPayloadParser() {
    super(TextJsonDecimals.READER);
  }

  @Override
  public boolean matches(byte[] payload, int offset, int length) {
    return startsWithJsonDocument(payload, offset, length);
  }

  /// Whether the region's first non-whitespace byte opens a JSON document. A decoder can only turn a top-level
  /// object into a row, but `[` is tolerated so detection does not misfire on top-level arrays.
  ///
  /// Shared with [PostgresJsonbPayloadParser], whose wire format is this same text JSON behind a version byte.
  static boolean startsWithJsonDocument(byte[] payload, int offset, int length) {
    for (int i = offset, end = offset + length; i < end; i++) {
      byte b = payload[i];
      // JSON insignificant whitespace: space, tab, LF, CR.
      if (b == ' ' || b == '\t' || b == '\n' || b == '\r') {
        continue;
      }
      return b == '{' || b == '[';
    }
    return false;
  }
}
