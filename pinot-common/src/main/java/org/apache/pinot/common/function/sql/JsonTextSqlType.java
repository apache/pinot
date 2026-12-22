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
package org.apache.pinot.common.function.sql;

/// Marks a Calcite type whose whole value is read as JSON text, such as an OPEN_STRUCT column. Functions that take a
/// JSON document (e.g. `JSON_EXTRACT_SCALAR`) accept it where they accept a JSON string, as the single-stage engine
/// does. The type itself may validate as something else, e.g. a MAP so that key lookups work.
///
/// An implementing type must reach execution as JSON text: the multi-stage plan converters must map it to
/// `ColumnDataType.JSON`, and the leaf stage must read it as strings.
public interface JsonTextSqlType {
}
