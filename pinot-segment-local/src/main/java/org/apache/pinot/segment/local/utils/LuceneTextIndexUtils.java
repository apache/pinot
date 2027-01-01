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
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.queries.spans.SpanMultiTermQueryWrapper;
import org.apache.lucene.queries.spans.SpanNearQuery;
import org.apache.lucene.queries.spans.SpanQuery;
import org.apache.lucene.queries.spans.SpanTermQuery;
import org.apache.lucene.queryparser.flexible.core.QueryNodeException;
import org.apache.lucene.queryparser.flexible.core.nodes.QueryNode;
import org.apache.lucene.queryparser.flexible.standard.StandardQueryParser;
import org.apache.lucene.queryparser.flexible.standard.builders.RegexpQueryNodeBuilder;
import org.apache.lucene.queryparser.flexible.standard.builders.StandardQueryTreeBuilder;
import org.apache.lucene.queryparser.flexible.standard.nodes.RegexpQueryNode;
import org.apache.lucene.search.AutomatonQuery;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.PrefixQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.RegexpQuery;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.WildcardQuery;
import org.apache.pinot.segment.local.segment.store.TextIndexUtils;
import org.apache.pinot.segment.spi.index.reader.TextMatchClause;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/// Utility class for Lucene text index operations.
/// Contains common methods for parsing options and creating query parsers.
public class LuceneTextIndexUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(LuceneTextIndexUtils.class);

  public static final String PARSER_CLASSIC = "CLASSIC";
  public static final String PARSER_STANDARD = "STANDARD";
  public static final String PARSER_COMPLEX = "COMPLEX";
  public static final String PARSER_MATCHPHRASE = "MATCHPHRASE";
  public static final String PARSER_MATCH = "MATCH";

  // Default operator constants
  public static final String DEFAULT_OPERATOR_AND = "AND";
  public static final String DEFAULT_OPERATOR_OR = "OR";

  // Boolean constants
  public static final String TRUE = "true";
  public static final String FALSE = "false";

  /// Option keys for Lucene text index configuration.
  /// These keys are used in the options string format: "key1=value1,key2=value2"
  public static class OptionKey {
    public static final String PARSER = "parser";
    public static final String DEFAULT_OPERATOR = "defaultOperator";
    public static final String ALLOW_LEADING_WILDCARD = "allowLeadingWildcard";
    public static final String ENABLE_POSITION_INCREMENTS = "enablePositionIncrements";
    public static final String AUTO_GENERATE_PHRASE_QUERIES = "autoGeneratePhraseQueries";
    public static final String SPLIT_ON_WHITESPACE = "splitOnWhitespace";
    public static final String LOWERCASE_EXPANDED_TERMS = "lowercaseExpandedTerms";
    public static final String ANALYZE_WILDCARD = "analyzeWildcard";
    public static final String FUZZY_PREFIX_LENGTH = "fuzzyPrefixLength";
    public static final String FUZZY_MIN_SIM = "fuzzyMinSim";
    public static final String LOCALE = "locale";
    public static final String TIME_ZONE = "timeZone";
    public static final String PHRASE_SLOP = "phraseSlop";
    public static final String MAX_DETERMINIZED_STATES = "maxDeterminizedStates";
    public static final String SLOP = "slop";
    public static final String IN_ORDER = "inOrder";
    public static final String ENABLE_PREFIX_MATCH = "enablePrefixMatch";
    public static final String MINIMUM_SHOULD_MATCH = "minimumShouldMatch";
  }

  // Parser class names
  public static final String STANDARD_QUERY_PARSER_CLASS =
      "org.apache.lucene.queryparser.flexible.standard.StandardQueryParser";
  public static final String COMPLEX_PHRASE_QUERY_PARSER_CLASS =
      "org.apache.lucene.queryparser.complexPhrase.ComplexPhraseQueryParser";
  public static final String CLASSIC_QUERY_PARSER = "org.apache.lucene.queryparser.classic.QueryParser";
  public static final String MATCHPHRASE_QUERY_PARSER_CLASS =
      "org.apache.pinot.segment.local.segment.index.text.lucene.parsers.PrefixPhraseQueryParser";
  public static final String MATCH_QUERY_PARSER_CLASS =
      "org.apache.pinot.segment.local.segment.index.text.lucene.parsers.MatchQueryParser";

  private LuceneTextIndexUtils() {
  }

  /// @param query a Lucene query
  /// @return a span query with 0 slop and the original clause order if the input query is boolean query with one or
  /// more prefix or wildcard subqueries; the same query otherwise.
  public static Query convertToMultiTermSpanQuery(Query query) {
    if (!(query instanceof BooleanQuery)) {
      return query;
    }
    LOGGER.debug("Perform rewriting for the phrase query {}.", query);
    ArrayList<SpanQuery> spanQueryLst = new ArrayList<>();
    boolean prefixOrSuffixQueryFound = false;
    for (BooleanClause clause : ((BooleanQuery) query).clauses()) {
      Query q = clause.query();
      if (q instanceof WildcardQuery || q instanceof PrefixQuery) {
        prefixOrSuffixQueryFound = true;
        spanQueryLst.add(new SpanMultiTermQueryWrapper<>((AutomatonQuery) q));
      } else if (q instanceof TermQuery) {
        spanQueryLst.add(new SpanTermQuery(((TermQuery) q).getTerm()));
      } else {
        LOGGER.info("query can not be handled currently {} ", q);
        return query;
      }
    }
    if (!prefixOrSuffixQueryFound) {
      return query;
    }
    SpanNearQuery spanNearQuery = new SpanNearQuery(spanQueryLst.toArray(new SpanQuery[0]), 0, true);
    LOGGER.debug("The phrase query {} is re-written as {}", query, spanNearQuery);
    return spanNearQuery;
  }

  /// Creates a Lucene QueryParser with the specified options and parses the query.
  /// This method uses reflection to dynamically apply options to the query parser.
  ///
  /// @param actualQuery The search query string
  /// @param options The parsed options wrapper
  /// @param column The column name for the search
  /// @param analyzer The Lucene analyzer to use
  /// @return The parsed Lucene Query object
  /// @throws RuntimeException if parser creation or query parsing fails
  public static Query createQueryParserWithOptions(String actualQuery, LuceneTextIndexOptions options, String column,
      Analyzer analyzer) {
    Map<String, String> optionsMap = options.getOptions();

    // Get parser type from options
    String parserType = options.getParser();
    String parserClassName;

    switch (parserType.toUpperCase()) {
      case PARSER_STANDARD:
        parserClassName = STANDARD_QUERY_PARSER_CLASS;
        break;
      case PARSER_COMPLEX:
        parserClassName = COMPLEX_PHRASE_QUERY_PARSER_CLASS;
        break;
      case PARSER_MATCHPHRASE:
        parserClassName = MATCHPHRASE_QUERY_PARSER_CLASS;
        break;
      case PARSER_MATCH:
        parserClassName = MATCH_QUERY_PARSER_CLASS;
        break;
      default:
        parserClassName = CLASSIC_QUERY_PARSER;
        break;
    }

    // Create parser instance and apply options
    try {
      Object parser;
      if (parserClassName.equals(STANDARD_QUERY_PARSER_CLASS)) {
        StandardQueryParser standardParser = new StandardQueryParser(analyzer);
        StandardQueryTreeBuilder builder = new StandardQueryTreeBuilder();
        builder.setBuilder(RegexpQueryNode.class, new RegexpQueryNodeBuilder() {
          @Override
          public RegexpQuery build(QueryNode queryNode)
              throws QueryNodeException {
            RegexpQueryNode regexpNode = (RegexpQueryNode) queryNode;
            LuceneRegexpAutomaton.validateConstructionBudget(regexpNode.textToBytesRef().utf8ToString());
            return super.build(queryNode);
          }
        });
        standardParser.setQueryBuilder(builder);
        parser = standardParser;
      } else {
        parser = TextIndexUtils.getQueryParserWithStringAndAnalyzerTypeConstructor(parserClassName)
            .newInstance(column, analyzer);
      }

      // Dynamically apply options using reflection
      Class<?> clazz = parser.getClass();
      for (Map.Entry<String, String> entry : optionsMap.entrySet()) {
        String key = entry.getKey();
        if (key.equals(OptionKey.PARSER)) {
          continue; // Skip parser option as it's only used for initialization
        }
        String value = entry.getValue();
        String setterName = "set" + Character.toUpperCase(key.charAt(0)) + key.substring(1);

        boolean found = false;
        for (Method method : clazz.getMethods()) {
          if (method.getName().equalsIgnoreCase(setterName) && method.getParameterCount() == 1) {
            try {
              Class<?> paramType = method.getParameterTypes()[0];
              Object paramValue;

              if (paramType == boolean.class || paramType == Boolean.class) {
                paramValue = Boolean.valueOf(value);
              } else if (paramType == int.class || paramType == Integer.class) {
                paramValue = Integer.valueOf(value);
              } else if (paramType == float.class || paramType == Float.class) {
                paramValue = Float.valueOf(value);
              } else if (paramType == double.class || paramType == Double.class) {
                paramValue = Double.valueOf(value);
              } else if (paramType.isEnum()) {
                paramValue = Enum.valueOf((Class<Enum>) paramType, value);
              } else {
                paramValue = value;
              }

              method.invoke(parser, paramValue);
              found = true;
              break;
            } catch (Exception e) {
              LOGGER.warn("Failed to apply option {}={}: {}", key, value, e.getMessage());
            }
          }
        }

        if (!found) {
          LOGGER.warn("Failed to apply option: {}={} (setter not found)", key, value);
        }
      }

      // Parse the query using the configured parser
      Query query;
      if (parser.getClass().getName().equals(STANDARD_QUERY_PARSER_CLASS)) {
        // StandardQueryParser uses parse(String, String) where second parameter is default field
        Method parseMethod = parser.getClass().getMethod("parse", String.class, String.class);
        query = (Query) parseMethod.invoke(parser, actualQuery, column);
      } else {
        // Other parsers (CLASSIC, COMPLEX, MATCHPHRASE) use parse(String)
        Method parseMethod = parser.getClass().getMethod("parse", String.class);
        query = (Query) parseMethod.invoke(parser, actualQuery);
      }

      return query;
    } catch (Exception e) {
      String msg = "Failed to create or parse query: " + e.getMessage();
      throw new RuntimeException(msg, e);
    }
  }

  /// Parse the options string into a map of key-value pairs.
  /// This method is now private and should be accessed through LuceneTextIndexOptions class.
  private static Map<String, String> parseOptionsString(String optionsString) {
    if (optionsString == null || optionsString.trim().isEmpty()) {
      return new HashMap<>();
    }

    Map<String, String> options = new HashMap<>();
    String[] keyValuePairs = optionsString.split(",");
    for (String keyValuePair : keyValuePairs) {
      String[] parts = keyValuePair.trim().split("=");
      if (parts.length == 2) {
        String key = parts[0].trim();
        String value = parts[1].trim();
        if (!key.isEmpty() && !value.isEmpty()) {
          options.put(key, value);
        }
      } else {
        LOGGER.warn("Invalid option format (expected key=value): {}", keyValuePair);
      }
    }
    return options;
  }

  /// Helper class to wrap the parsed Lucene text index options.
  /// Similar to DistinctCountOffHeapAggregationFunction.Parameters pattern.
  public static class LuceneTextIndexOptions {
    private final Map<String, String> _options;

    public LuceneTextIndexOptions(String optionsString) {
      _options = parseOptionsString(optionsString);
    }

    public Map<String, String> getOptions() {
      return _options;
    }

    public String getParser() {
      return _options.getOrDefault(OptionKey.PARSER, PARSER_CLASSIC);
    }

    public String getDefaultOperator() {
      return _options.getOrDefault(OptionKey.DEFAULT_OPERATOR, DEFAULT_OPERATOR_OR);
    }

    public boolean isAllowLeadingWildcard() {
      return Boolean.parseBoolean(_options.getOrDefault(OptionKey.ALLOW_LEADING_WILDCARD, FALSE));
    }

    public boolean isEnablePositionIncrements() {
      return Boolean.parseBoolean(_options.getOrDefault(OptionKey.ENABLE_POSITION_INCREMENTS, TRUE));
    }

    public boolean isAutoGeneratePhraseQueries() {
      return Boolean.parseBoolean(_options.getOrDefault(OptionKey.AUTO_GENERATE_PHRASE_QUERIES, FALSE));
    }

    public boolean isSplitOnWhitespace() {
      return Boolean.parseBoolean(_options.getOrDefault(OptionKey.SPLIT_ON_WHITESPACE, TRUE));
    }

    public boolean isLowercaseExpandedTerms() {
      return Boolean.parseBoolean(_options.getOrDefault(OptionKey.LOWERCASE_EXPANDED_TERMS, TRUE));
    }

    public boolean isAnalyzeWildcard() {
      return Boolean.parseBoolean(_options.getOrDefault(OptionKey.ANALYZE_WILDCARD, FALSE));
    }

    public int getFuzzyPrefixLength() {
      return Integer.parseInt(_options.getOrDefault(OptionKey.FUZZY_PREFIX_LENGTH, "0"));
    }

    public float getFuzzyMinSim() {
      return Float.parseFloat(_options.getOrDefault(OptionKey.FUZZY_MIN_SIM, "2.0"));
    }

    public String getLocale() {
      return _options.getOrDefault(OptionKey.LOCALE, "en");
    }

    public String getTimeZone() {
      return _options.getOrDefault(OptionKey.TIME_ZONE, "UTC");
    }

    public int getPhraseSlop() {
      return Integer.parseInt(_options.getOrDefault(OptionKey.PHRASE_SLOP, "0"));
    }

    public int getMaxDeterminizedStates() {
      return Integer.parseInt(_options.getOrDefault(OptionKey.MAX_DETERMINIZED_STATES, "10000"));
    }

    public int getSlop() {
      return Integer.parseInt(_options.getOrDefault(OptionKey.SLOP, "0"));
    }

    public boolean isInOrder() {
      return Boolean.parseBoolean(_options.getOrDefault(OptionKey.IN_ORDER, "true"));
    }

    public boolean isEnablePrefixMatch() {
      return Boolean.parseBoolean(_options.getOrDefault(OptionKey.ENABLE_PREFIX_MATCH, "false"));
    }

    public String getMinimumShouldMatch() {
      return _options.getOrDefault(OptionKey.MINIMUM_SHOULD_MATCH, null);
    }
  }

  /// Creates LuceneTextIndexOptions from a string.
  /// This is a convenience method for creating the options wrapper.
  ///
  /// @param optionsString The options string in format "key1=value1,key2=value2"
  /// @return The LuceneTextIndexOptions wrapper
  public static LuceneTextIndexOptions createOptions(String optionsString) {
    return new LuceneTextIndexOptions(optionsString);
  }

  /// Parses the search query of one clause of a conjunction, see [#createConjunctionQuery].
  @FunctionalInterface
  public interface ClauseParser<E extends Exception> {
    Query parse(TextMatchClause clause)
        throws E;
  }

  /// Returns the query that evaluates a conjunction of `TEXT_MATCH` predicates in a single search: a document matches
  /// it when it matches the query of every clause that is not negated and the query of no negated clause.
  ///
  /// `parser` parses the search query of each clause on its own, so a search query means in the conjunction what it
  /// means as the query of a search of its own. In particular, a search query that analyzes to no term parses to a
  /// query without clauses, which matches no document, and so does the conjunction it is a clause of, unless the
  /// clause is negated. The same string as a part of one longer search string is dropped by the parser instead.
  ///
  /// The clauses that are not negated are filters, since a conjunction selects documents and is never scored.
  ///
  /// Lucene counts the clauses of the whole query against its clause limit, so a search of the returned query can
  /// exceed the limit when the query of each clause meets it, see [#exceedsClauseLimit].
  public static <E extends Exception> Query createConjunctionQuery(List<TextMatchClause> clauses,
      ClauseParser<E> parser)
      throws E {
    BooleanQuery.Builder builder = new BooleanQuery.Builder();
    for (TextMatchClause clause : clauses) {
      builder.add(parser.parse(clause), clause.negated() ? BooleanClause.Occur.MUST_NOT : BooleanClause.Occur.FILTER);
    }
    return builder.build();
  }

  /// Returns whether `t` reports, itself or through one of its causes, that a query exceeds the clause limit of
  /// Lucene, see [IndexSearcher#getMaxClauseCount]. The report can arrive wrapped: a parser turns it into a parse
  /// failure, and a search that runs on another thread into the failure of its task.
  ///
  /// Lucene checks the limit on the rewritten query as a whole when a search starts, before the search collects any
  /// document. A search of a query of [#createConjunctionQuery] can therefore exceed the limit when each clause meets
  /// it as a search of its own. Evaluating the clauses one by one after such a failure makes the conjunction fail on
  /// the limit only when one of its clauses does, and then with the failure of that clause.
  public static boolean exceedsClauseLimit(Throwable t) {
    for (Throwable cause = t; cause != null; cause = cause.getCause()) {
      if (cause instanceof IndexSearcher.TooManyClauses) {
        return true;
      }
    }
    return false;
  }

  /// Counts the documents matching `query` without materializing their ids.
  ///
  /// A `count(*)` over a text filter only needs the size of the match set. Collecting every matching doc id
  /// into a bitmap first costs time proportional to the number of matches, which on a frequent term over a
  /// large segment is most of the query.
  ///
  /// Runs as an ordinary search with a counting collector, so the `BulkScorer` path is preserved for the
  /// shapes that need to iterate -- conjunctions, disjunctions and phrases, which are most of them. Per leaf,
  /// [Weight#count] is tried first and the leaf is skipped entirely when it can answer from index metadata,
  /// the same shortcut [org.apache.lucene.search.TotalHitCountCollector] uses.
  ///
  /// The query is passed through unwrapped so that it produces the same cache key as the doc-id path, rather
  /// than a second [org.apache.lucene.search.LRUQueryCache] entry for the same predicate.
  ///
  /// Counts are invariant under Pinot's Lucene-to-Pinot doc id translation, which is 1:1, so no translator is
  /// needed here. Callers that cannot guarantee that mapping must not use this method.
  ///
  /// @return the number of matching documents
  public static int countWithoutMaterializing(IndexSearcher searcher, Query query)
      throws IOException {
    CountingCollector collector = new CountingCollector();
    searcher.search(query, collector);
    return collector.getTotalHits();
  }

  /// Counts matches without recording them, taking [Weight#count] where a leaf can answer from index
  /// metadata and collecting otherwise.
  ///
  /// Mirrors [LuceneDocIdCollector]'s termination handling: a termination is converted to
  /// [CollectionTerminatedException] so Lucene unwinds cleanly, and the real reason is read back later from
  /// [QueryThreadContext#getTerminateException].
  private static final class CountingCollector implements Collector {
    private Weight _weight;
    private int _totalHits;

    @Override
    public void setWeight(Weight weight) {
      _weight = weight;
    }

    @Override
    public ScoreMode scoreMode() {
      return ScoreMode.COMPLETE_NO_SCORES;
    }

    int getTotalHits() {
      return _totalHits;
    }

    @Override
    public LeafCollector getLeafCollector(LeafReaderContext context)
        throws IOException {
      int leafCount = _weight == null ? -1 : _weight.count(context);
      if (leafCount != -1) {
        _totalHits += leafCount;
        // Nothing to visit in this leaf; Lucene treats this as a clean stop for this leaf only.
        throw new CollectionTerminatedException();
      }
      return new LeafCollector() {
        private int _numCollected;

        @Override
        public void setScorer(Scorable scorer) {
          // Not scoring.
        }

        @Override
        public void collect(int doc) {
          try {
            QueryThreadContext.checkTerminationAndSampleUsagePeriodically(_numCollected++, "LuceneCountCollector");
          } catch (RuntimeException e) {
            throw new CollectionTerminatedException();
          }
          _totalHits++;
        }
      };
    }
  }
}
