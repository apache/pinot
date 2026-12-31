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
package org.apache.pinot.segment.local.realtime.impl.invertedindex;

import it.unimi.dsi.fastutil.ints.Int2FloatMap;
import java.io.File;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import javax.annotation.Nullable;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.queryparser.classic.QueryParserBase;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.SearcherManager;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.RoaringBitmapUtils;
import org.apache.pinot.segment.local.segment.creator.impl.text.LuceneTextIndexCreator;
import org.apache.pinot.segment.local.segment.index.readers.text.LuceneDocScoreCollector;
import org.apache.pinot.segment.local.segment.index.readers.text.LuceneTextScoreStatsUtils;
import org.apache.pinot.segment.local.segment.store.TextIndexUtils;
import org.apache.pinot.segment.local.utils.LuceneTextIndexUtils;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.segment.spi.index.mutable.MutableTextIndex;
import org.apache.pinot.segment.spi.index.reader.QueryScopedCache;
import org.apache.pinot.segment.spi.index.reader.TextMatchClause;
import org.apache.pinot.segment.spi.index.reader.TextScoreStats;
import org.apache.pinot.spi.exception.QueryException;
import org.roaringbitmap.IntIterator;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.slf4j.LoggerFactory;


/// Lucene text index reader supporting near realtime search. An instance of this
/// is created per consuming segment by [org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImpl].
/// Internally it uses [LuceneTextIndexCreator] for adding documents to the lucene index
/// as and when they are indexed by the consuming segment.
public class RealtimeLuceneTextIndex implements MutableTextIndex {
  private static final org.slf4j.Logger LOGGER = LoggerFactory.getLogger(RealtimeLuceneTextIndex.class);
  private static final RealtimeLuceneTextIndexSearcherPool SEARCHER_POOL =
      RealtimeLuceneTextIndexSearcherPool.getInstance();
  private final LuceneTextIndexCreator _indexCreator;
  private SearcherManager _searcherManager;
  private Analyzer _analyzer;
  private Constructor<QueryParserBase> _queryParserClassConstructor;
  private final String _column;
  private final String _segmentName;
  private final boolean _reuseMutableIndex;
  private boolean _enablePrefixSuffixMatchingInPhraseQueries = false;
  private final RealtimeLuceneRefreshListener _refreshListener;
  private final RealtimeLuceneIndexRefreshManager.SearcherManagerHolder _searcherManagerHolder;

  /// Created by [org.apache.pinot.segment.local.indexsegment.mutable.MutableSegmentImpl]
  /// for each column on which text index has been enabled
  /// @param column column name
  /// @param segmentIndexDir realtime segment consumer dir
  /// @param segmentName realtime segment name
  /// @param config the table index config
  public RealtimeLuceneTextIndex(String column, File segmentIndexDir, String segmentName, TextIndexConfig config) {
    _column = column;
    _segmentName = segmentName;
    try {
      // indexCreator.close() is necessary for cleaning up the resources associated with lucene
      // index writer that was indexing data realtime. We close the indexCreator
      // when the realtime segment is destroyed (we would have already committed the
      // segment and converted it into offline before destroy is invoked)
      // So committing the lucene index for the realtime in-memory segment is not necessary
      // as it is already part of the offline segment after the conversion.
      // This is why "commitOnClose" is set to false when creating the lucene index writer
      // for realtime
      _indexCreator =
          new LuceneTextIndexCreator(column, new File(segmentIndexDir.getAbsolutePath() + "/" + segmentName),
              false /* commitOnClose */, false, null, null, config);
      IndexWriter indexWriter = _indexCreator.getIndexWriter();
      _searcherManager = new SearcherManager(indexWriter, false, false, null);

      LLCSegmentName llcSegmentName = new LLCSegmentName(segmentName);
      _refreshListener = new RealtimeLuceneRefreshListener(llcSegmentName.getTableName(), segmentName, column,
          llcSegmentName.getPartitionGroupId(), _indexCreator::getNumDocs);
      _searcherManager.addListener(_refreshListener);
      _analyzer = _indexCreator.getAnalyzer();
      _queryParserClassConstructor =
          TextIndexUtils.getQueryParserWithStringAndAnalyzerTypeConstructor(config.getLuceneQueryParserClass());
      _enablePrefixSuffixMatchingInPhraseQueries = config.isEnablePrefixSuffixMatchingInPhraseQueries();
      _reuseMutableIndex = config.isReuseMutableIndex();

      // Submit the searcher manager to the global pool for refreshing
      _searcherManagerHolder =
          new RealtimeLuceneIndexRefreshManager.SearcherManagerHolder(segmentName, column, _searcherManager);
      RealtimeLuceneIndexRefreshManager.getInstance().addSearcherManagerHolder(_searcherManagerHolder);
    } catch (Exception e) {
      LOGGER.error("Failed to instantiate realtime Lucene index reader for column {}, exception {}", column,
          e.getMessage());
      throw new RuntimeException(e);
    }
  }

  /// Adds a new document.
  @Override
  public void add(String document) {
    _indexCreator.add(document);
  }

  /// Adds a new document, made up of multiple values.
  @Override
  public void add(String[] documents) {
    _indexCreator.add(documents, documents.length);
  }

  @Override
  public ImmutableRoaringBitmap getDictIds(String searchQuery) {
    throw new UnsupportedOperationException();
  }

  @Override
  public MutableRoaringBitmap getDocIds(String searchQuery, int numDocs) {
    MutableRoaringBitmap docIds = getDocIdsWithoutOptions(searchQuery);
    RoaringBitmapUtils.truncate(docIds, numDocs);
    return docIds;
  }

  @Override
  public MutableRoaringBitmap getDocIds(String searchQuery, @Nullable String optionsString, int numDocs) {
    MutableRoaringBitmap docIds = searchDocIds(searchQuery, optionsString);
    RoaringBitmapUtils.truncate(docIds, numDocs);
    return docIds;
  }

  private MutableRoaringBitmap searchDocIds(String searchQuery, @Nullable String optionsString) {
    if (optionsString != null && !optionsString.trim().isEmpty()) {
      LuceneTextIndexUtils.LuceneTextIndexOptions options = LuceneTextIndexUtils.createOptions(optionsString);
      Map<String, String> optionsMap = options.getOptions();
      if (!optionsMap.isEmpty()) {
        return getDocIdsWithOptions(searchQuery, options);
      }
    }
    return getDocIdsWithoutOptions(searchQuery);
  }

  // TODO: Consider creating a base class (e.g., BaseLuceneTextIndexReader) to avoid code duplication
  // for getDocIdsWithOptions method across LuceneTextIndexReader, MultiColumnLuceneTextIndexReader,
  // RealtimeLuceneTextIndex, and MultiColumnRealtimeLuceneTextIndex
  private MutableRoaringBitmap getDocIdsWithOptions(String actualQuery,
      LuceneTextIndexUtils.LuceneTextIndexOptions options) {
    MutableRoaringBitmap docIDs = new MutableRoaringBitmap();
    RealtimeLuceneDocIdCollector docIDCollector = new RealtimeLuceneDocIdCollector(docIDs);
    // Search is executed in SEARCHER_POOL which is wrapped with contextAwareExecutorService(executor, false).
    // This propagates QueryThreadContext for CPU/memory tracking without registering the task for cancellation,
    // preventing Thread.interrupt() during Lucene search which could corrupt FSDirectory.
    // See https://github.com/apache/lucene/issues/3315 and https://github.com/apache/lucene/issues/9309
    Future<MutableRoaringBitmap> searchFuture = SEARCHER_POOL.getExecutorService().submit(
        () -> executeSearchWithOptions(actualQuery, options, docIDCollector));
    try {
      return searchFuture.get();
    } catch (InterruptedException e) {
      docIDCollector.markShouldCancel();
      throw new RuntimeException("TEXT_MATCH query interrupted while querying the consuming segment " + _segmentName
          + " for column " + _column + " with search query: " + actualQuery, e);
    } catch (Exception e) {
      throw new RuntimeException("Failed while searching the realtime text index for segment " + _segmentName
          + " for column " + _column + " with search query: " + actualQuery, e);
    }
  }

  /// Executes Lucene search with options. Extracted to a separate method for clarity.
  private MutableRoaringBitmap executeSearchWithOptions(String actualQuery,
      LuceneTextIndexUtils.LuceneTextIndexOptions options, RealtimeLuceneDocIdCollector docIDCollector)
      throws Exception {
    IndexSearcher indexSearcher = null;
    try {
      Query query = LuceneTextIndexUtils.createQueryParserWithOptions(actualQuery, options, _column, _analyzer);
      indexSearcher = _searcherManager.acquire();
      indexSearcher.search(query, docIDCollector);
      return getPinotDocIds(indexSearcher, docIDCollector.getDocIds());
    } finally {
      if (indexSearcher != null) {
        try {
          _searcherManager.release(indexSearcher);
        } catch (Exception e) {
          LOGGER.error("Failed while releasing searcher manager for column {}", _column, e);
        }
      }
    }
  }

  private MutableRoaringBitmap getDocIdsWithoutOptions(String searchQuery) {
    MutableRoaringBitmap docIDs = new MutableRoaringBitmap();
    RealtimeLuceneDocIdCollector docIDCollector = new RealtimeLuceneDocIdCollector(docIDs);
    // Search is executed in SEARCHER_POOL which is wrapped with contextAwareExecutorService(executor, false).
    // This propagates QueryThreadContext for CPU/memory tracking without registering the task for cancellation,
    // preventing Thread.interrupt() during Lucene search which could corrupt FSDirectory.
    // See https://github.com/apache/lucene/issues/3315 and https://github.com/apache/lucene/issues/9309
    Future<MutableRoaringBitmap> searchFuture = SEARCHER_POOL.getExecutorService().submit(
        () -> executeSearchWithoutOptions(searchQuery, docIDCollector));
    try {
      return searchFuture.get();
    } catch (InterruptedException e) {
      docIDCollector.markShouldCancel();
      throw new RuntimeException("TEXT_MATCH query interrupted while querying the consuming segment " + _segmentName
          + " for column " + _column + " with search query: " + searchQuery, e);
    } catch (Exception e) {
      throw new RuntimeException("Failed while searching the realtime text index for segment " + _segmentName
          + " for column " + _column + " with search query: " + searchQuery, e);
    }
  }

  /// Executes Lucene search without options.
  private MutableRoaringBitmap executeSearchWithoutOptions(String searchQuery,
      RealtimeLuceneDocIdCollector docIDCollector) throws Exception {
    IndexSearcher indexSearcher = null;
    try {
      Query query = parseQueryWithoutOptions(searchQuery);
      indexSearcher = _searcherManager.acquire();
      indexSearcher.search(query, docIDCollector);
      return getPinotDocIds(indexSearcher, docIDCollector.getDocIds());
    } finally {
      if (indexSearcher != null) {
        try {
          _searcherManager.release(indexSearcher);
        } catch (Exception e) {
          LOGGER.error(
              "Failed while releasing the searcher manager for realtime text index for column {}, exception {}",
              _column, e.getMessage());
        }
      }
    }
  }

  /// Evaluates the conjunction in a single search, on one searcher, see
  /// [LuceneTextIndexUtils#createConjunctionQuery]. Each search query is parsed as the query of a predicate of its own.
  ///
  /// When that search exceeds the clause limit of Lucene, see [LuceneTextIndexUtils#exceedsClauseLimit], the clauses
  /// are evaluated one by one instead. Their searches are started from the calling thread, not from the task of the
  /// failed search: a task of the searcher pool must not wait for other tasks of the pool.
  @Override
  public MutableRoaringBitmap getDocIds(List<TextMatchClause> clauses, @Nullable QueryScopedCache queryScopedCache,
      int numDocs) {
    RealtimeLuceneDocIdCollector docIdCollector = new RealtimeLuceneDocIdCollector(new MutableRoaringBitmap());
    // The search runs on the searcher pool, see getDocIdsWithOptions
    Future<MutableRoaringBitmap> searchFuture =
        SEARCHER_POOL.getExecutorService().submit(() -> executeConjunctionSearch(clauses, docIdCollector));
    MutableRoaringBitmap docIds;
    try {
      docIds = searchFuture.get();
    } catch (InterruptedException e) {
      docIdCollector.markShouldCancel();
      throw new RuntimeException("TEXT_MATCH query interrupted while querying the consuming segment " + _segmentName
          + " for column " + _column + " with search queries: " + clauses, e);
    } catch (Exception e) {
      if (LuceneTextIndexUtils.exceedsClauseLimit(e)) {
        return MutableTextIndex.super.getDocIds(clauses, queryScopedCache, numDocs);
      }
      throw new RuntimeException("Failed while searching the realtime text index for segment " + _segmentName
          + " for column " + _column + " with search queries: " + clauses, e);
    }
    RoaringBitmapUtils.truncate(docIds, numDocs);
    return docIds;
  }

  private MutableRoaringBitmap executeConjunctionSearch(List<TextMatchClause> clauses,
      RealtimeLuceneDocIdCollector docIdCollector)
      throws Exception {
    Query query = LuceneTextIndexUtils.createConjunctionQuery(clauses,
        clause -> parseQuery(clause.searchQuery(), clause.optionsString()));
    IndexSearcher indexSearcher = _searcherManager.acquire();
    try {
      indexSearcher.search(query, docIdCollector);
      return getPinotDocIds(indexSearcher, docIdCollector.getDocIds());
    } finally {
      releaseSearcher(indexSearcher);
    }
  }

  private Query parseQueryWithoutOptions(String searchQuery)
      throws Exception {
    // Lucene query parsers are generally stateful and a new instance must be created per query.
    QueryParserBase parser = _queryParserClassConstructor.newInstance(_column, _analyzer);
    if (_enablePrefixSuffixMatchingInPhraseQueries) {
      // Note: Lucene's built-in QueryParser has limited wildcard functionality in phrase queries. It does not use
      // the provided analyzer when wildcards are present, defaulting to the default analyzer for tokenization.
      // Additionally, it does not support wildcards that span across terms.
      // For more details, see: https://github.com/elastic/elasticsearch/issues/22540
      // Workaround: Use a custom query parser that correctly implements wildcard searches.
      parser.setAllowLeadingWildcard(true);
    }
    Query query = parser.parse(searchQuery);
    if (_enablePrefixSuffixMatchingInPhraseQueries) {
      // Note: Lucene's built-in QueryParser has limited wildcard functionality in phrase queries. It does not use
      // the provided analyzer when wildcards are present, defaulting to the default analyzer for tokenization.
      // Additionally, it does not support wildcards that span across terms.
      // For more details, see: https://github.com/elastic/elasticsearch/issues/22540
      // Workaround: Use a custom query parser that correctly implements wildcard searches.
      query = LuceneTextIndexUtils.convertToMultiTermSpanQuery(query);
    }
    return query;
  }

  @Override
  public Int2FloatMap getDocScores(String searchQuery, @Nullable String optionsString, int numDocs) {
    return getDocScores(searchQuery, optionsString, null, numDocs);
  }

  @Override
  public Int2FloatMap getDocScores(String searchQuery, @Nullable String optionsString,
      @Nullable TextScoreStats globalStats, int numDocs) {
    // Created here so an interrupted query thread can cancel the search it stops waiting for
    LuceneDocScoreCollector collector = LuceneDocScoreCollector.forConsumingSegment(numDocs);
    return runOnSearcherPool(() -> {
      Query query = parseQuery(searchQuery, optionsString);
      IndexSearcher acquiredSearcher = _searcherManager.acquire();
      try {
        IndexSearcher indexSearcher =
            LuceneTextScoreStatsUtils.scoringSearcher(acquiredSearcher, query, _column, globalStats);
        return collector.collectScores(indexSearcher, query);
      } finally {
        releaseSearcher(acquiredSearcher);
      }
    }, "scoring", searchQuery, collector::markShouldCancel);
  }

  @Override
  public TextScoreStats getTextScoreStats(String searchQuery, @Nullable String optionsString) {
    return runOnSearcherPool(() -> {
      Query query = parseQuery(searchQuery, optionsString);
      IndexSearcher indexSearcher = _searcherManager.acquire();
      try {
        return LuceneTextScoreStatsUtils.collect(indexSearcher, query, _column);
      } finally {
        releaseSearcher(indexSearcher);
      }
    }, "collecting text score statistics on", searchQuery, null);
  }

  /// Runs a Lucene task on the searcher pool, like getDocIds: avoids interrupting a Lucene search on the query thread
  /// (see getDocIdsWithOptions).
  private <T> T runOnSearcherPool(Callable<T> task, String action, String searchQuery, @Nullable Runnable onInterrupt) {
    Future<T> searchFuture = SEARCHER_POOL.getExecutorService().submit(task);
    try {
      return searchFuture.get();
    } catch (InterruptedException e) {
      searchFuture.cancel(false);
      if (onInterrupt != null) {
        onInterrupt.run();
      }
      throw new RuntimeException("TEXT_SCORE interrupted while querying the consuming segment " + _segmentName
          + " for column " + _column + " with search query: " + searchQuery, e);
    } catch (ExecutionException e) {
      if (e.getCause() instanceof QueryException cause) {
        throw cause;
      }
      throw new RuntimeException("Failed while " + action + " the realtime text index for segment " + _segmentName
          + " for column " + _column + " with search query: " + searchQuery, e);
    }
  }

  private Query parseQuery(String searchQuery, @Nullable String optionsString)
      throws Exception {
    if (optionsString != null && !optionsString.trim().isEmpty()) {
      LuceneTextIndexUtils.LuceneTextIndexOptions options = LuceneTextIndexUtils.createOptions(optionsString);
      if (!options.getOptions().isEmpty()) {
        return LuceneTextIndexUtils.createQueryParserWithOptions(searchQuery, options, _column, _analyzer);
      }
    }
    return parseQueryWithoutOptions(searchQuery);
  }

  private void releaseSearcher(IndexSearcher indexSearcher) {
    try {
      _searcherManager.release(indexSearcher);
    } catch (Exception e) {
      LOGGER.error("Failed while releasing the searcher manager for realtime text index for column {}", _column, e);
    }
  }

  // TODO: Optimize this similar to how we have done for offline/completed segments.
  // Pre-built mapping will not work for realtime. We need to build an on-the-fly cache
  // as queries are coming in.
  private MutableRoaringBitmap getPinotDocIds(IndexSearcher indexSearcher, MutableRoaringBitmap luceneDocIds) {
    IntIterator luceneDocIDIterator = luceneDocIds.getIntIterator();
    MutableRoaringBitmap actualDocIDs = new MutableRoaringBitmap();
    try {
      StoredFields storedFields = indexSearcher.storedFields();
      while (luceneDocIDIterator.hasNext()) {
        int luceneDocId = luceneDocIDIterator.next();
        Document document = storedFields.document(luceneDocId);
        int pinotDocId = Integer.parseInt(document.get(LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME));
        actualDocIDs.add(pinotDocId);
      }
    } catch (Exception e) {
      LOGGER.error("Failure while retrieving document from index for column {}, exception {}", _column, e.getMessage());
      throw new RuntimeException(e);
    }
    return actualDocIDs;
  }

  @Override
  public void commit() {
    if (!_reuseMutableIndex) {
      return;
    }
    try {
      _indexCreator.getIndexWriter().commit();
      // Set the SearcherManagerHolder.indexClosed() flag to stop generating refreshed readers
      _searcherManagerHolder.getLock().lock();
      try {
        _searcherManagerHolder.setIndexClosed();
        // Block for one final refresh, to ensure queries are fully up to date while segment is being converted
        _searcherManager.maybeRefreshBlocking();
      } finally {
        _searcherManagerHolder.getLock().unlock();
      }
      // It is OK to close the index writer as we are done indexing, and no more refreshes will take place
      // The SearcherManager will still provide an up-to-date reader via .acquire()
      _indexCreator.getIndexWriter().close();
    } catch (Exception e) {
      LOGGER.error("Failed to commit the realtime lucene text index for column {}, exception {}", _column,
          e.getMessage());
      throw new RuntimeException(e);
    }
  }

  @Override
  public void close() {
    try {
      // Set the SearcherManagerHolder.indexClosed() flag to stop generating refreshed readers. If completionMode is
      // set as DOWNLOAD, then commit() will not be called the flag must be set here.
      _searcherManagerHolder.getLock().lock();
      try {
        _searcherManagerHolder.setIndexClosed();
      } finally {
        _searcherManagerHolder.getLock().unlock();
      }
      _searcherManager.close();
      _searcherManager = null;
      _refreshListener.close(); // clean up metrics prior to closing _indexCreator, as they contain a reference to it
      _indexCreator.close();
    } catch (Exception e) {
      LOGGER.error("Failed while closing the realtime text index for column {}, exception {}", _column, e.getMessage());
      throw new RuntimeException(e);
    }
  }

  public SearcherManager getSearcherManager() {
    return _searcherManager;
  }

  @Override
  public int getSearchableDocCount() {
    // The refresh listener records a lower bound that can miss documents added during a refresh.
    SearcherManager searcherManager = _searcherManager;
    IndexSearcher indexSearcher = null;
    try {
      indexSearcher = searcherManager.acquire();
      // Lucene can keep a document it rejects as a deleted one, so only live documents are counted.
      return indexSearcher.getIndexReader().numDocs();
    } catch (IOException e) {
      throw new RuntimeException("Failed to get searchable document count for realtime text index for segment "
          + _segmentName + " for column " + _column, e);
    } finally {
      if (indexSearcher != null) {
        try {
          searcherManager.release(indexSearcher);
        } catch (IOException e) {
          LOGGER.error("Failed while releasing searcher manager for column {}", _column, e);
        }
      }
    }
  }
}
