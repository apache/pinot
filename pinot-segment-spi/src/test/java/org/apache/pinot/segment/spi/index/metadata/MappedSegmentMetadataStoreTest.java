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
package org.apache.pinot.segment.spi.index.metadata;

import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;


/// Checks [MappedSegmentMetadataStore] layout invariants that need no segment.
public class MappedSegmentMetadataStoreTest {
  private static final int CACHE_LINE_SIZE = 64;

  @Test
  public void testBoundFieldsStayInOneCacheLine() {
    // Pruning reads a record's min/max tags and raw values together. A mapped sidecar starts on a page boundary, so
    // they share one cache line when every record's bound fields start on a line boundary and fit in one line.
    assertEquals((MappedSegmentMetadataStore.HEADER_SIZE + MappedSegmentMetadataStore.MIN_TAG) % CACHE_LINE_SIZE, 0);
    assertEquals(MappedSegmentMetadataStore.RECORD_SIZE % CACHE_LINE_SIZE, 0);
    assertTrue(MappedSegmentMetadataStore.MAX_RAW + Long.BYTES - MappedSegmentMetadataStore.MIN_TAG <= CACHE_LINE_SIZE);
  }
}
