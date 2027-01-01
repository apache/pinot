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
package org.apache.pinot.common.datatable;


/// A complete table would exceed the response budget. The size includes all wire sections. The byte count is
/// immutable and safe to read across threads without retaining the table.
public final class DataTableSizeLimitException extends IllegalStateException {
  private final long _sizeBytes;

  public DataTableSizeLimitException(String stage, long sizeBytes, long limitBytes) {
    super("Serialized query response exceeds threshold: stage=" + stage + ", bytes=" + sizeBytes
        + ", limit=" + limitBytes);
    _sizeBytes = sizeBytes;
  }

  public long getSizeBytes() {
    return _sizeBytes;
  }
}
