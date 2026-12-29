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
package org.apache.pinot.segment.local.segment.creator.impl.text;

/// Thrown by the text index of a consuming segment when Lucene rejects a document for a term longer than it allows or
/// for a non-transient failure of the analyzer.
///
/// By the time this is thrown, the index holds a document without text in place of the rejected one. So it still has
/// one document for every row, the documents after it keep their doc ids, and the segment can keep the row and be
/// sealed. Any other failure to add a document, including a transient analyzer failure that an immutable build
/// rethrows, gives no such guarantee and is not reported with this exception.
public class RejectedTextDocumentException extends RuntimeException {

  public RejectedTextDocumentException(String message, Throwable cause) {
    super(message, cause);
  }
}
