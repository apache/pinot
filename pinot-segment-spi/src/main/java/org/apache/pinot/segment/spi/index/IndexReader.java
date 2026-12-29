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

package org.apache.pinot.segment.spi.index;

import java.io.Closeable;


/// Reader of an index of a segment.
///
/// A reader returns only documents the caller counted. A method that returns documents, as ids, as a range or in a
/// map, takes `numDocs`, the number of documents the caller counted in the segment, and returns only the documents
/// below it. The caller counts every document of an immutable segment, so its readers can ignore the argument, and the
/// methods of an index that only immutable segments have do not take it. A consuming segment keeps indexing after the
/// caller counted, so its readers leave out the documents added since. A method restricted to documents the caller
/// gives, such as a filtered vector search, returns only those.
///
/// A returned bitmap can be shared with the reader and its other callers, so a caller that modifies it copies it
/// first, unless the reader states that it returns a new bitmap on each call.
public interface IndexReader extends Closeable {
}
