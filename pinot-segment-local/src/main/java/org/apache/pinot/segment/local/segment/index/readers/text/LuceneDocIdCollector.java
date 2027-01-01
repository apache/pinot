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
package org.apache.pinot.segment.local.segment.index.readers.text;

import java.io.IOException;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.roaringbitmap.buffer.MutableRoaringBitmap;


/// A simple collector created to bypass all the heap heavy process
/// of collecting the results in Lucene. Lucene by default will
/// create a [org.apache.lucene.search.TopScoreDocCollector]
/// which internally uses a [org.apache.lucene.search.TopDocsCollector]
/// and uses a PriorityQueue to maintain the top results. From the heap usage
/// experiments (please see the design doc), we found out that this was
/// substantially contributing to heap whereas we currently don't need any
/// scoring or top doc collecting.
/// Every time Lucene finds a matching document for the text search query,
/// a callback is invoked into this collector that simply collects the
/// matching doc's docID. We store the docID in a bitmap to be traversed later
/// as part of doc id iteration etc.
public class LuceneDocIdCollector implements Collector {

  private static final int BATCH_SIZE = 4096;

  private final MutableRoaringBitmap _docIds;
  private final DocIdTranslator _docIdTranslator;

  public LuceneDocIdCollector(MutableRoaringBitmap docIds, DocIdTranslator docIdTranslator) {
    _docIds = docIds;
    _docIdTranslator = docIdTranslator;
  }

  @Override
  public ScoreMode scoreMode() {
    return ScoreMode.COMPLETE_NO_SCORES;
  }

  @Override
  public LeafCollector getLeafCollector(LeafReaderContext context) {
    return new LeafCollector() {
      // Matches arrive in increasing doc ID order within a leaf, and leaves in increasing docBase order, so the
      // translated IDs are appended in batches with addN instead of one binary-searched add per match.
      private final int[] _buffer = new int[BATCH_SIZE];
      private int _size;
      private int _numDocsCollected = 0;

      @Override
      public void setScorer(Scorable scorer)
          throws IOException {
        // we don't use scoring, so this is NO-OP
      }

      @Override
      public void collect(int doc)
          throws IOException {
        checkTermination(_numDocsCollected++);
        // Compute the absolute lucene docID across
        // sub-indexes because that's how the lookup table in docIdTranslator is built
        _buffer[_size++] = _docIdTranslator.getPinotDocId(context.docBase + doc);
        if (_size == BATCH_SIZE) {
          flush();
        }
      }

      @Override
      public void collect(DocIdStream stream)
          throws IOException {
        stream.forEach(this::collect);
      }

      @Override
      public void finish() {
        flush();
      }

      private void flush() {
        if (_size > 0) {
          _docIds.addN(_buffer, 0, _size);
          _size = 0;
        }
      }
    };
  }

  private static void checkTermination(int numDocsCollected) {
    try {
      QueryThreadContext.checkTerminationAndSampleUsagePeriodically(numDocsCollected, "LuceneDocIdCollector");
    } catch (RuntimeException e) {
      // Why CollectionTerminatedException: Lucene's IndexSearcher.search() specially handles this exception
      // to gracefully stop document collection without treating it as an error. If we let the original
      // TerminationException propagate, Lucene would wrap it and log errors unnecessarily.
      //
      // How termination info is preserved: When checkTerminationAndSampleUsagePeriodically() throws
      // TerminationException (for OOM/timeout), it's already stored in QueryExecutionContext._terminateException
      // before being thrown. After search completes, higher-level code retrieves the actual error via
      // QueryThreadContext.getTerminateException() to include proper error details in query response.
      throw new CollectionTerminatedException();
    }
  }
}
