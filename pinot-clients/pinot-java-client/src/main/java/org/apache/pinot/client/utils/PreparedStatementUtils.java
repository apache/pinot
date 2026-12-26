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
package org.apache.pinot.client.utils;

import org.apache.pinot.client.PinotClientException;


/// Placeholder handling shared by the prepared statements of the Java client.
///
/// Every `?` in the query template is a placeholder, and placeholders are numbered from 0 in the order they appear.
/// This class is stateless and thread-safe.
public class PreparedStatementUtils {
  private PreparedStatementUtils() {
  }

  /// Returns the number of `?` placeholders in the given query template.
  public static int getParameterCount(String query) {
    int parameterCount = 0;
    int index = query.indexOf('?');
    while (index != -1) {
      parameterCount++;
      index = query.indexOf('?', index + 1);
    }
    return parameterCount;
  }

  /// Returns the query template with each `?` placeholder replaced by the rendered value at the same index.
  ///
  /// The template is scanned once and each value is appended literally, so a value that contains `?`, `$` or `\`
  /// does not change how later placeholders are filled.
  ///
  /// @param query The query template
  /// @param parameters The rendered values, one for each placeholder in the template
  /// @throws PinotClientException If a placeholder has no value
  public static String fillStatementWithParameters(String query, String[] parameters) {
    StringBuilder statement = new StringBuilder(query.length());
    int parameterIndex = 0;
    int start = 0;
    int placeholder = query.indexOf('?');
    while (placeholder != -1) {
      String parameter = parameters[parameterIndex];
      if (parameter == null) {
        throw new PinotClientException("No value set for parameter at index " + parameterIndex);
      }
      statement.append(query, start, placeholder).append(parameter);
      parameterIndex++;
      start = placeholder + 1;
      placeholder = query.indexOf('?', start);
    }
    return statement.append(query, start, query.length()).toString();
  }
}
