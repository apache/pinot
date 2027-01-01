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
package org.apache.pinot.spi.data.readers;

import java.util.Locale;

public enum FileFormat {
  AVRO, GZIPPED_AVRO, CSV, JSON, PINOT, THRIFT, PARQUET, ORC, PROTO, ARROW, BSON, OTHER;

  /// Converts an input format string to the corresponding FileFormat enum.
  /// Handles known aliases (e.g., "protobuf" -> PROTO).
  ///
  /// @param inputFormat the input format string (case-insensitive)
  /// @return the corresponding FileFormat
  /// @throws IllegalArgumentException if the format is unknown
  public static FileFormat fromString(String inputFormat) {
    // Handle known aliases (case-insensitive)
    if ("protobuf".equalsIgnoreCase(inputFormat)) {
      return PROTO;
    }
    return valueOf(inputFormat.toUpperCase(Locale.ROOT));
  }
}
