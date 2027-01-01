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
package org.apache.pinot.segment.local.utils;

import java.io.IOException;
import java.util.Collection;
import java.util.Random;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.search.CheckedIntConsumer;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.FilterCollector;
import org.apache.lucene.search.FilterLeafCollector;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.SimpleCollector;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.pinot.spi.accounting.ThreadAccountant;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.query.QueryExecutionContext;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.CommonConstants.Accounting;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// Pins that [LuceneTextIndexUtils.CountingCollector] counts a bulk-scored window with a single call instead of
/// replaying it document by document, which is what the [LeafCollector] default does, and that it keeps the
/// termination check cadence of the per-document path. The collector is package-private only so these tests can
/// hand it windows directly; the public count API cannot show whether a window was iterated.
public class LuceneCountingCollectorTest {
  private static final String COLUMN = "body";
  private static final int NUM_DOCS = 12_000;
  private static final int NUM_LEAVES = 2;

  private Directory _directory;

  /// A two-leaf index of log-like lines where a few terms are frequent enough for Lucene's bulk scorers, with every
  /// 7th document deleted so windows arrive with live docs already masked out.
  @BeforeClass
  public void setUp()
      throws IOException {
    _directory = new ByteBuffersDirectory();
    Random random = new Random(42);
    String[] terms = {"error", "failed", "order", "charge", "cache"};
    double[] probabilities = {0.10, 0.20, 0.15, 0.06, 0.08};
    IndexWriterConfig writerConfig =
        new IndexWriterConfig(new StandardAnalyzer()).setMergePolicy(NoMergePolicy.INSTANCE);
    try (IndexWriter writer = new IndexWriter(_directory, writerConfig)) {
      StringBuilder builder = new StringBuilder();
      for (int i = 0; i < NUM_DOCS; i++) {
        builder.setLength(0);
        for (int t = 0; t < terms.length; t++) {
          if (random.nextDouble() < probabilities[t]) {
            builder.append(terms[t]).append(' ');
          }
        }
        if (random.nextDouble() < 0.04) {
          builder.append("place order ");
        }
        Document document = new Document();
        document.add(new StringField("id", Integer.toString(i), Field.Store.NO));
        document.add(new TextField(COLUMN, builder.append("host").append(i % 50).toString(), Field.Store.NO));
        writer.addDocument(document);
        if ((i + 1) % (NUM_DOCS / NUM_LEAVES) == 0) {
          writer.commit();
        }
      }
      for (int i = 0; i < NUM_DOCS; i += 7) {
        writer.deleteDocuments(new Term("id", Integer.toString(i)));
      }
      writer.commit();
    }
  }

  @AfterClass
  public void tearDown()
      throws IOException {
    _directory.close();
  }

  @DataProvider(name = "bulkScoredQueries")
  public static Object[][] bulkScoredQueries()
      throws Exception {
    QueryParser parser = new QueryParser(COLUMN, new StandardAnalyzer());
    return new Object[][]{
        {parser.parse("failed AND order")}, {parser.parse("error OR failed")},
        {parser.parse("(error OR charge) AND failed")}, {parser.parse("error OR failed OR charge OR cache")}
    };
  }

  /// On a real index with deletions, Lucene hands the collector windows that it must count without iterating, and the
  /// count equals the live matching documents. Windows reach the collector as count-only streams, so the
  /// [LeafCollector] default, which iterates them, fails the test.
  @Test(dataProvider = "bulkScoredQueries")
  public void testBulkScoredWindowsAreCountedWithoutIteration(Query query)
      throws IOException {
    try (DirectoryReader indexReader = DirectoryReader.open(_directory)) {
      assertEquals(indexReader.leaves().size(), NUM_LEAVES);
      assertTrue(indexReader.hasDeletions());
      IndexSearcher searcher = new IndexSearcher(indexReader);
      int[] numCollected = new int[1];
      search(searcher, query, new SimpleCollector() {
        @Override
        public void collect(int doc) {
          numCollected[0]++;
        }

        @Override
        public ScoreMode scoreMode() {
          return ScoreMode.COMPLETE_NO_SCORES;
        }
      });

      LuceneTextIndexUtils.CountingCollector countingCollector = new LuceneTextIndexUtils.CountingCollector();
      int[] numWindows = new int[1];
      search(searcher, query, new FilterCollector(countingCollector) {
        @Override
        public LeafCollector getLeafCollector(LeafReaderContext context)
            throws IOException {
          return new FilterLeafCollector(super.getLeafCollector(context)) {
            @Override
            public void collect(DocIdStream stream)
                throws IOException {
              numWindows[0]++;
              in.collect(new CountOnlyDocIdStream(stream));
            }
          };
        }
      });
      assertTrue(numWindows[0] > 0, "Lucene did not bulk-score: " + query);
      assertEquals(countingCollector.getTotalHits(), numCollected[0]);
      assertEquals(LuceneTextIndexUtils.countWithoutMaterializing(searcher, query), numCollected[0]);
    }
  }

  /// Termination is checked on the first document of a leaf and again each time the leaf's count crosses a multiple
  /// of the check interval, whether documents arrive one at a time, as a window or as a range.
  @Test
  public void testTerminationIsCheckedOncePerCheckInterval()
      throws IOException {
    int interval = QueryThreadContext.CHECK_TERMINATION_AND_SAMPLE_USAGE_RECORD_MASK + 1;
    // Usage is sampled once per termination check.
    ThreadAccountant accountant = mock(ThreadAccountant.class);
    try (QueryThreadContext ignored = QueryThreadContext.open(executionContext(600_000L), accountant)) {
      LuceneTextIndexUtils.CountingCollector collector = new LuceneTextIndexUtils.CountingCollector();
      LeafCollector leafCollector = collector.getLeafCollector(null);
      leafCollector.collect(0);
      verify(accountant, times(1)).sampleUsage();
      leafCollector.collect(new CountOnlyDocIdStream(interval - 2));
      verify(accountant, times(1)).sampleUsage();
      leafCollector.collect(new CountOnlyDocIdStream(2));
      verify(accountant, times(2)).sampleUsage();
      leafCollector.collectRange(0, 3 * interval);
      verify(accountant, times(3)).sampleUsage();
      assertEquals(collector.getTotalHits(), 4 * interval + 1);
    }
  }

  /// A termination raised while counting a window becomes a [CollectionTerminatedException], so Lucene stops the leaf
  /// cleanly, and the window is not counted.
  @Test
  public void testTerminationStopsTheLeafWithoutCountingTheWindow()
      throws IOException {
    try (QueryThreadContext ignored =
        QueryThreadContext.open(executionContext(-60_000L), ThreadAccountantUtils.getNoOpAccountant())) {
      LuceneTextIndexUtils.CountingCollector collector = new LuceneTextIndexUtils.CountingCollector();
      LeafCollector leafCollector = collector.getLeafCollector(null);
      assertThrows(CollectionTerminatedException.class, () -> leafCollector.collect(new CountOnlyDocIdStream(3000)));
      assertEquals(collector.getTotalHits(), 0);
    }
  }

  private static QueryExecutionContext executionContext(long deadlineFromNowMs) {
    long deadlineMs = System.currentTimeMillis() + deadlineFromNowMs;
    return new QueryExecutionContext(QueryExecutionContext.QueryType.SSE, 1L, "cid", Accounting.DEFAULT_WORKLOAD_NAME,
        deadlineMs, deadlineMs, deadlineMs, "brokerId", "instanceId", "");
  }

  /// Runs `collector` over the whole index. The searcher has no executor, so a single collector sees every leaf.
  private static void search(IndexSearcher searcher, Query query, Collector collector)
      throws IOException {
    searcher.search(query, new CollectorManager<Collector, Void>() {
      @Override
      public Collector newCollector() {
        return collector;
      }

      @Override
      public Void reduce(Collection<Collector> collectors) {
        return null;
      }
    });
  }

  /// A stream that only supports counting, so any fallback to per-document iteration fails the test. Counts either a
  /// fixed number of documents or what a wrapped Lucene window holds.
  private static final class CountOnlyDocIdStream extends DocIdStream {
    private final DocIdStream _delegate;
    private int _remaining;

    CountOnlyDocIdStream(int numDocs) {
      _delegate = null;
      _remaining = numDocs;
    }

    CountOnlyDocIdStream(DocIdStream delegate) {
      _delegate = delegate;
    }

    @Override
    public void forEach(int upTo, CheckedIntConsumer<IOException> consumer) {
      throw new AssertionError("window was iterated instead of counted");
    }

    @Override
    public int count(int upTo)
        throws IOException {
      if (_delegate != null) {
        return _delegate.count(upTo);
      }
      int count = _remaining;
      _remaining = 0;
      return count;
    }

    @Override
    public int intoArray(int upTo, int[] array) {
      throw new AssertionError("window was iterated instead of counted");
    }

    @Override
    public boolean mayHaveRemaining() {
      return _delegate != null ? _delegate.mayHaveRemaining() : _remaining > 0;
    }
  }
}
