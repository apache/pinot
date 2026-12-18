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
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MultiTermQuery;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.RegexpQuery;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.pinot.spi.accounting.ThreadAccountant;
import org.apache.pinot.spi.accounting.ThreadAccountantUtils;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.query.QueryExecutionContext;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.apache.pinot.spi.utils.CommonConstants.Accounting;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Checks suffix counts against Lucene across leaves, repeated terms, Unicode, missing fields and fallback cases.
public class SuffixRegexpCountTest {
  @Test
  public void testPausedDirectoryBuildDoesNotBlockOtherQueries()
      throws Exception {
    try (var directory = new ByteBuffersDirectory(); var analyzer = new StandardAnalyzer();
        var writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))) {
      for (int i = 0; i < 64; i++) {
        writer.addDocument(List.of(new StringField("body", i < 32 ? "action" : "reaction", Field.Store.NO)));
      }
      try (var reader = DirectoryReader.open(writer); var workers = Executors.newFixedThreadPool(2)) {
        var index = new ImmutableTermPostings(reader, 1 << 20);
        var warm = new TermQuery(new Term("body", "action"));
        var cold = new TermQuery(new Term("body", "reaction"));
        var cached = index.match(warm);
        assertEquals(cached.getCardinality(), 32);
        var paused = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var accountant = mock(ThreadAccountant.class);
        when(accountant.waitIfPaused()).thenAnswer(invocation -> {
          paused.countDown();
          resume.await();
          return true;
        });
        var suffix = new RegexpQuery(new Term("body", ".*tion"));
        var fill = workers.submit(() -> {
          try (var context = QueryThreadContext.open(QueryExecutionContext.forSseTest(), accountant)) {
            return index.count(suffix);
          }
        });
        try {
          assertTrue(paused.await(10, TimeUnit.SECONDS));
          // A retained term is still usable. A miss can immediately delegate to Lucene.
          assertSame(workers.submit(() -> index.match(warm)).get(5, TimeUnit.SECONDS), cached);
          assertNull(workers.submit(() -> index.match(cold)).get(5, TimeUnit.SECONDS));
          var either = new BooleanQuery.Builder().add(warm, Occur.SHOULD).add(cold, Occur.SHOULD).build();
          assertEquals(workers.submit(() -> index.count(either)).get(5, TimeUnit.SECONDS).intValue(), -1);
          assertEquals(workers.submit(() -> index.count(suffix)).get(5, TimeUnit.SECONDS).intValue(), -1);
          var prefix = new PrefixQuery(new Term("body", "react"));
          assertNull(workers.submit(() -> index.match(prefix)).get(5, TimeUnit.SECONDS));
        } finally {
          resume.countDown();
        }
        assertEquals(fill.get(5, TimeUnit.SECONDS).intValue(), 64);
        assertEquals(index.count(suffix), 64);
        assertEquals(index.match(cold).getCardinality(), 32);
      }
    }
  }

  @Test
  public void testInsufficientPostingBudgetDelegatesMissAndKeepsPublishedTerm()
      throws IOException {
    try (var directory = new ByteBuffersDirectory(); var analyzer = new StandardAnalyzer();
        var writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))) {
      for (int i = 0; i < 4096; i++) {
        writer.addDocument(List.of(new StringField("body", i % 2 == 0 ? "action" : "reaction", Field.Store.NO)));
      }
      try (var reader = DirectoryReader.open(writer)) {
        var first = new TermQuery(new Term("body", "action"));
        var second = new TermQuery(new Term("body", "reaction"));
        var either = new BooleanQuery.Builder().add(first, Occur.SHOULD).add(second, Occur.SHOULD).build();
        // A small budget cannot pay for even one dense term. Do not rebuild both postings on every count.
        var tiny = new ImmutableTermPostings(reader, 256);
        assertEquals(tiny.count(either), -1);
        assertNull(tiny.match(first));
        assertNull(tiny.match(new PrefixQuery(new Term("body", "act"))));
        // Alternating IDs put one serialized posting in this budget but leave no room for a second one.
        var index = new ImmutableTermPostings(reader, 4500);
        var cached = index.match(first);
        assertEquals(cached.getCardinality(), 2048);
        assertNull(index.match(second));
        assertEquals(index.count(either), -1);
        assertSame(index.match(first), cached);
        assertEquals(new IndexSearcher(reader).count(either), 4096);
      }
    }
  }

  @Test
  public void testOversizedBucketAndLimitedBudgetPreserveExactCount()
      throws IOException {
    try (var directory = new ByteBuffersDirectory(); var analyzer = new StandardAnalyzer();
        var writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))) {
      for (int i = 0; i < 2500; i++) {
        var doc = new Document();
        doc.add(new StringField("body", "distinct_long_prefix_" + i + "_abc", Field.Store.NO));
        if (i % 20 == 0) {
          doc.add(new StringField("body", "zabc", Field.Store.NO));
        }
        writer.addDocument(doc);
      }
      try (var reader = DirectoryReader.open(writer)) {
        var query = new RegexpQuery(new Term("body", ".*abc"));
        var sparse = SuffixTermDirectory.build(reader, "body", 9000);
        assertNotNull(sparse);
        assertTrue(sparse.charge() <= 9000);
        assertNull(sparse.leaf(0).terms(query.getCompiled().commonSuffixRef));
        assertEquals(SuffixRegexpCount.tryCount(reader, query, 4096, sparse), 2500);
        assertNull(SuffixTermDirectory.build(reader, "body", 12));
      }
    }
  }

  @Test
  public void testExactCountsAndFallbacks()
      throws IOException {
    try (var directory = new ByteBuffersDirectory(); var analyzer = new StandardAnalyzer();
        var writer = new IndexWriter(directory,
            new IndexWriterConfig(analyzer).setMergePolicy(NoMergePolicy.INSTANCE))) {
      var random = new Random(743131);
      String[] tokens = {"station", "ection", "aaation", "a🎤猫猫", "尾猫猫", "foo", "xion", "n"};
      for (int i = 0; i < 800; i++) {
        var document = new Document();
        document.add(new StringField("id", Integer.toString(i), Field.Store.NO));
        if (i / 100 != 2) {
          for (int r = 0; r <= i % 8; r++) {
            document.add(new StringField("body", tokens[random.nextInt(tokens.length)], Field.Store.NO));
          }
        }
        writer.addDocument(document);
        if (i % 100 == 99) {
          writer.commit();
        }
      }
      try (var reader = DirectoryReader.open(writer)) {
        assertTrue(reader.leaves().size() > 1);
        var directoryIndex = SuffixTermDirectory.build(reader, "body", 1 << 20);
        var searcher = new IndexSearcher(reader);
        searcher.setQueryCache(null);
        for (String regex : List.of(".*tion", ".*(at|ec)tion", ".*猫猫", ".*🎤猫猫", ".*(aa|foo)tion", ".*zz")) {
          var query = new RegexpQuery(new Term("body", regex));
          assertEquals(SuffixRegexpCount.tryCount(reader, query, 4096, null), searcher.count(query), regex);
          assertEquals(SuffixRegexpCount.tryCount(reader, query, 4096, directoryIndex), searcher.count(query), regex);
        }
        assertEquals(SuffixRegexpCount.tryCount(reader, new RegexpQuery(new Term("absent", ".*tion")), 4096, null), 0);
        for (String unsupported : List.of("pre.*", ".*", ".*t", ".*tion.*")) {
          var query = new RegexpQuery(new Term("body", unsupported));
          assertEquals(SuffixRegexpCount.tryCount(reader, query, 4096, null), -1);
        }
        var query = new RegexpQuery(new Term("body", ".*tion"));
        assertEquals(SuffixRegexpCount.tryCount(reader, query, 1, null), -1);
        var topTerms = new RegexpQuery(new Term("body", ".*tion"), RegExp.ALL, 0,
            RegexpQuery.DEFAULT_PROVIDER, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT,
            new MultiTermQuery.TopTermsScoringBooleanQueryRewrite(1));
        assertEquals(SuffixRegexpCount.tryCount(reader, topTerms, 4096, null), -1);

        long expired = System.currentTimeMillis() - 60_000;
        var expiredContext = new QueryExecutionContext(QueryExecutionContext.QueryType.SSE, 1L, "id",
            Accounting.DEFAULT_WORKLOAD_NAME, expired, expired, expired, "broker", "server", "");
        var index = new ImmutableTermPostings(reader, 1 << 20);
        try (var context = QueryThreadContext.open(expiredContext, ThreadAccountantUtils.getNoOpAccountant())) {
          assertEquals(expectThrows(QueryException.class, () -> SuffixRegexpCount.tryCount(reader, query, 4096, null))
              .getErrorCode(), QueryErrorCode.EXECUTION_TIMEOUT);
          assertEquals(expectThrows(QueryException.class, () -> index.count(query)).getErrorCode(),
              QueryErrorCode.EXECUTION_TIMEOUT);
        }
        // The cancelled build must release the shared permit so a later miss can fill.
        assertEquals(index.match(new TermQuery(new Term("id", "3"))).getCardinality(), 1);
      }
      writer.deleteDocuments(new Term("id", "3"));
      try (var deleted = DirectoryReader.open(writer)) {
        assertTrue(deleted.hasDeletions());
        assertEquals(SuffixRegexpCount.tryCount(deleted, new RegexpQuery(new Term("body", ".*tion")), 4096, null), -1);
      }
    }
  }
}
