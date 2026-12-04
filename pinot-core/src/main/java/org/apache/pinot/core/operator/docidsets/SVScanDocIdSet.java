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
package org.apache.pinot.core.operator.docidsets;

import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.core.common.BlockDocIdSet;
import org.apache.pinot.core.operator.dociditerators.SVScanDocIdIterator;
import org.apache.pinot.core.operator.filter.predicate.PredicateEvaluator;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;


public final class SVScanDocIdSet implements BlockDocIdSet {
  private final SVScanDocIdIterator _docIdIterator;

  public SVScanDocIdSet(PredicateEvaluator predicateEvaluator, DataSource dataSource, int numDocs, int batchSize,
      Map<String, String> queryOptions) {
    this(predicateEvaluator, dataSource, numDocs, batchSize, queryOptions, null);
  }

  /// @param nullBitmap the null documents that the scan skips, or `null` to match every document on its stored value
  public SVScanDocIdSet(PredicateEvaluator predicateEvaluator, DataSource dataSource, int numDocs, int batchSize,
      Map<String, String> queryOptions, @Nullable ImmutableRoaringBitmap nullBitmap) {
    _docIdIterator =
        new SVScanDocIdIterator(predicateEvaluator, dataSource, numDocs, batchSize, queryOptions, nullBitmap);
  }

  @Override
  public SVScanDocIdIterator iterator() {
    return _docIdIterator;
  }

  @Override
  public boolean isScanBased() {
    return true;
  }

  @Override
  public long getNumEntriesScannedInFilter() {
    return _docIdIterator.getNumEntriesScanned();
  }
}
