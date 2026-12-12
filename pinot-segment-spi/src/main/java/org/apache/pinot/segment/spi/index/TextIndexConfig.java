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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;
import org.apache.pinot.segment.spi.utils.CsvParser;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.config.table.IndexConfig;


public class TextIndexConfig extends IndexConfig {
  private static final int LUCENE_INDEX_DEFAULT_MAX_BUFFER_SIZE_MB = 500;
  private static final boolean LUCENE_INDEX_DEFAULT_USE_COMPOUND_FILE = true;
  private static final boolean LUCENE_INDEX_ENABLE_PREFIX_SUFFIX_MATCH_IN_PHRASE_SEARCH = false;
  private static final boolean LUCENE_INDEX_REUSE_MUTABLE_INDEX = false;
  private static final int LUCENE_INDEX_NRT_CACHING_DIRECTORY_MAX_BUFFER_SIZE_MB = 0;
  private static final boolean LUCENE_INDEX_DEFAULT_USE_AND_FOR_MULTI_TERM_QUERIES = false;
  private static final boolean LUCENE_USE_LOG_BYTE_SIZE_MERGE_POLICY = false;
  private static final DocIdTranslatorMode LUCENE_TRANSLATOR_MODE = null;
  private static final boolean LUCENE_INDEX_DEFAULT_CASE_SENSITIVE_INDEX = false;
  private static final boolean LUCENE_INDEX_DEFAULT_STORE_IN_SEGMENT_FILE = false;
  private static final boolean LUCENE_INDEX_DEFAULT_BUILD_ON_DICTIONARY = false;

  // keep in sync with constructor!
  private static final List<String> PROPERTY_NAMES = List.of(
      "disabled", "rawValue", "queryCache", "useANDForMultiTermQueries", "stopWordsInclude", "stopWordsExclude",
      "luceneUseCompoundFile", "luceneMaxBufferSizeMB", "luceneAnalyzerClass", "luceneAnalyzerClassArgs",
      "luceneAnalyzerClassArgTypes", "luceneQueryParserClass", "enablePrefixSuffixMatchingInPhraseQueries",
      "reuseMutableIndex", "luceneNRTCachingDirectoryMaxBufferSizeMB", "useLogByteSizeMergePolicy",
      "docIdTranslatorMode", "caseSensitive", "storeInSegmentFile", "buildOnDictionary", "termPostingsCacheBytes"
  );

  public static final TextIndexConfig DISABLED =
      new TextIndexConfig(true, null, false, false, List.of(), List.of(), false,
          LUCENE_INDEX_DEFAULT_MAX_BUFFER_SIZE_MB, null, null, null, null, false, false, 0, false, null,
          LUCENE_INDEX_DEFAULT_CASE_SENSITIVE_INDEX, LUCENE_INDEX_DEFAULT_STORE_IN_SEGMENT_FILE,
          LUCENE_INDEX_DEFAULT_BUILD_ON_DICTIONARY);

  @Nullable
  private final Object _rawValueForTextIndex;
  private final boolean _enableQueryCache;
  private final boolean _useANDForMultiTermQueries;
  private final List<String> _stopWordsInclude;
  private final List<String> _stopWordsExclude;
  private final boolean _luceneUseCompoundFile;
  private final int _luceneMaxBufferSizeMB;
  private final String _luceneAnalyzerClass;
  private final List<String> _luceneAnalyzerClassArgs;
  private final List<String> _luceneAnalyzerClassArgTypes;
  private final String _luceneQueryParserClass;
  private final boolean _enablePrefixSuffixMatchingInPhraseQueries;
  private final boolean _reuseMutableIndex;
  private final int _luceneNRTCachingDirectoryMaxBufferSizeMB;
  private final boolean _useLogByteSizeMergePolicy;
  private final DocIdTranslatorMode _docIdTranslatorMode;
  private final boolean _caseSensitive;
  private final boolean _storeInSegmentFile;
  private final boolean _buildOnDictionary;
  private final int _termPostingsCacheBytes;

  public enum DocIdTranslatorMode {
    /// Keep load-time and reused-mutable mappings. Fresh immutable indexes still drop verified identity mappings.
    Default,
    /// Drop verified identity mappings, including when reusing mutable indexes.
    TryOptimize,
    /// Use Lucene document IDs without constructing or verifying a mapping.
    Skip;

    static DocIdTranslatorMode of(String mode) {
      if (mode == null) {
        return null;
      }
      for (DocIdTranslatorMode value : values()) {
        if (value.name().equalsIgnoreCase(mode)) {
          return value;
        }
      }

      return null;
    }
  }

  public TextIndexConfig(Boolean disabled, Object rawValueForTextIndex, boolean enableQueryCache,
      boolean useANDForMultiTermQueries, List<String> stopWordsInclude, List<String> stopWordsExclude,
      Boolean luceneUseCompoundFile, Integer luceneMaxBufferSizeMB, String luceneAnalyzerClass,
      String luceneAnalyzerClassArgs, String luceneAnalyzerClassArgTypes, String luceneQueryParserClass,
      Boolean enablePrefixSuffixMatchingInPhraseQueries, Boolean reuseMutableIndex,
      Integer luceneNRTCachingDirectoryMaxBufferSizeMB, Boolean useLogByteSizeMergePolicy,
      DocIdTranslatorMode docIdTranslatorMode) {
    this(disabled, rawValueForTextIndex, enableQueryCache, useANDForMultiTermQueries,
        stopWordsInclude, stopWordsExclude, luceneUseCompoundFile, luceneMaxBufferSizeMB, luceneAnalyzerClass,
        luceneAnalyzerClassArgs, luceneAnalyzerClassArgTypes, luceneQueryParserClass,
        enablePrefixSuffixMatchingInPhraseQueries, reuseMutableIndex,
        luceneNRTCachingDirectoryMaxBufferSizeMB, useLogByteSizeMergePolicy, docIdTranslatorMode,
        LUCENE_INDEX_DEFAULT_CASE_SENSITIVE_INDEX, LUCENE_INDEX_DEFAULT_STORE_IN_SEGMENT_FILE,
        LUCENE_INDEX_DEFAULT_BUILD_ON_DICTIONARY);
  }

  /// @deprecated Use the new constructor with storeInSegmentFile parameter instead.
  /// This constructor will be removed in a future version.
  @Deprecated
  public TextIndexConfig(Boolean luceneUseCompoundFile, Object rawValue,
                        boolean noRawData, boolean enableQueryCache, List<String> stopWordsInclude,
                        List<String> stopWordsExclude, Boolean useAndForMultiTermQueries,
                        Integer maxResultCacheSize, String stopWordsIncludeKey, String stopWordsExcludeKey,
                        String useAndForMultiTermQueriesKey, String maxResultCacheSizeKey,
                        Boolean enablePrefixSuffixMatching, Boolean enablePrefixSuffixPhraseMatching,
                        Integer maxResultCacheSizeKeyInt, Boolean storeInSegmentFile,
                        DocIdTranslatorMode docIdTranslatorMode, Boolean enablePrefixSuffixMatchingKey) {
    // Call the new constructor with default storeInSegmentFile value
    this(storeInSegmentFile, rawValue, enableQueryCache,
         useAndForMultiTermQueries != null ? useAndForMultiTermQueries : false,
         stopWordsInclude != null ? stopWordsInclude : new ArrayList<>(),
         stopWordsExclude != null ? stopWordsExclude : new ArrayList<>(),
         luceneUseCompoundFile, maxResultCacheSize, null, null, null, null,
         enablePrefixSuffixPhraseMatching != null ? enablePrefixSuffixPhraseMatching : false,
         false, 0, false, docIdTranslatorMode,
         enablePrefixSuffixMatchingKey != null ? enablePrefixSuffixMatchingKey : false,
         storeInSegmentFile != null ? storeInSegmentFile : false,
         LUCENE_INDEX_DEFAULT_BUILD_ON_DICTIONARY);
  }

  /// Retained for binary compatibility (pre-`buildOnDictionary`). Delegates to the canonical constructor with
  /// `buildOnDictionary` defaulted to false.
  public TextIndexConfig(Boolean disabled, @Nullable Object rawValueForTextIndex, boolean enableQueryCache,
      boolean useANDForMultiTermQueries, List<String> stopWordsInclude, List<String> stopWordsExclude,
      Boolean luceneUseCompoundFile, Integer luceneMaxBufferSizeMB, String luceneAnalyzerClass,
      Object luceneAnalyzerClassArgs, Object luceneAnalyzerClassArgTypes, String luceneQueryParserClass,
      Boolean enablePrefixSuffixMatchingInPhraseQueries, Boolean reuseMutableIndex,
      Integer luceneNRTCachingDirectoryMaxBufferSizeMB, Boolean useLogByteSizeMergePolicy,
      DocIdTranslatorMode docIdTranslatorMode, Boolean caseSensitive, Boolean storeInSegmentFile) {
    this(disabled, rawValueForTextIndex, enableQueryCache, useANDForMultiTermQueries, stopWordsInclude,
        stopWordsExclude, luceneUseCompoundFile, luceneMaxBufferSizeMB, luceneAnalyzerClass, luceneAnalyzerClassArgs,
        luceneAnalyzerClassArgTypes, luceneQueryParserClass, enablePrefixSuffixMatchingInPhraseQueries,
        reuseMutableIndex, luceneNRTCachingDirectoryMaxBufferSizeMB, useLogByteSizeMergePolicy, docIdTranslatorMode,
        caseSensitive, storeInSegmentFile, LUCENE_INDEX_DEFAULT_BUILD_ON_DICTIONARY);
  }

  /// Retained for callers compiled against the configuration without a postings budget.
  public TextIndexConfig(Boolean disabled,
      @Nullable Object rawValueForTextIndex,
      boolean enableQueryCache,
      boolean useANDForMultiTermQueries,
      List<String> stopWordsInclude,
      List<String> stopWordsExclude,
      Boolean luceneUseCompoundFile,
      Integer luceneMaxBufferSizeMB,
      String luceneAnalyzerClass,
      Object luceneAnalyzerClassArgs,
      Object luceneAnalyzerClassArgTypes,
      String luceneQueryParserClass,
      Boolean enablePrefixSuffixMatchingInPhraseQueries,
      Boolean reuseMutableIndex,
      Integer luceneNRTCachingDirectoryMaxBufferSizeMB,
      Boolean useLogByteSizeMergePolicy,
      DocIdTranslatorMode docIdTranslatorMode,
      Boolean caseSensitive,
      Boolean storeInSegmentFile,
      Boolean buildOnDictionary) {
    this(disabled, rawValueForTextIndex, enableQueryCache, useANDForMultiTermQueries, stopWordsInclude,
        stopWordsExclude, luceneUseCompoundFile, luceneMaxBufferSizeMB, luceneAnalyzerClass,
        luceneAnalyzerClassArgs, luceneAnalyzerClassArgTypes, luceneQueryParserClass,
        enablePrefixSuffixMatchingInPhraseQueries, reuseMutableIndex, luceneNRTCachingDirectoryMaxBufferSizeMB,
        useLogByteSizeMergePolicy, docIdTranslatorMode, caseSensitive, storeInSegmentFile, buildOnDictionary, 0);
  }

  @JsonCreator
  public TextIndexConfig(@JsonProperty("disabled") Boolean disabled,
      @JsonProperty("rawValue") @Nullable Object rawValueForTextIndex,
      @JsonProperty("queryCache") boolean enableQueryCache,
      @JsonProperty("useANDForMultiTermQueries") boolean useANDForMultiTermQueries,
      @JsonProperty("stopWordsInclude") List<String> stopWordsInclude,
      @JsonProperty("stopWordsExclude") List<String> stopWordsExclude,
      @JsonProperty("luceneUseCompoundFile") Boolean luceneUseCompoundFile,
      @JsonProperty("luceneMaxBufferSizeMB") Integer luceneMaxBufferSizeMB,
      @JsonProperty("luceneAnalyzerClass") String luceneAnalyzerClass,
      @JsonProperty("luceneAnalyzerClassArgs") Object luceneAnalyzerClassArgs,
      @JsonProperty("luceneAnalyzerClassArgTypes") Object luceneAnalyzerClassArgTypes,
      @JsonProperty("luceneQueryParserClass") String luceneQueryParserClass,
      @JsonProperty("enablePrefixSuffixMatchingInPhraseQueries") Boolean enablePrefixSuffixMatchingInPhraseQueries,
      @JsonProperty("reuseMutableIndex") Boolean reuseMutableIndex,
      @JsonProperty("luceneNRTCachingDirectoryMaxBufferSizeMB") Integer luceneNRTCachingDirectoryMaxBufferSizeMB,
      @JsonProperty("useLogByteSizeMergePolicy") Boolean useLogByteSizeMergePolicy,
      @JsonProperty("docIdTranslatorMode") DocIdTranslatorMode docIdTranslatorMode,
      @JsonProperty("caseSensitive") Boolean caseSensitive,
      @JsonProperty("storeInSegmentFile") Boolean storeInSegmentFile,
      @JsonProperty("buildOnDictionary") Boolean buildOnDictionary,
      @JsonProperty("termPostingsCacheBytes") int termPostingsCacheBytes) {
    super(disabled);
    _rawValueForTextIndex = rawValueForTextIndex;
    _enableQueryCache = enableQueryCache;
    _useANDForMultiTermQueries = useANDForMultiTermQueries;
    _stopWordsInclude = stopWordsInclude;
    _stopWordsExclude = stopWordsExclude;
    _luceneUseCompoundFile =
        luceneUseCompoundFile == null ? LUCENE_INDEX_DEFAULT_USE_COMPOUND_FILE : luceneUseCompoundFile;
    _luceneMaxBufferSizeMB =
        luceneMaxBufferSizeMB == null ? LUCENE_INDEX_DEFAULT_MAX_BUFFER_SIZE_MB : luceneMaxBufferSizeMB;
    _luceneAnalyzerClass = (luceneAnalyzerClass == null || luceneAnalyzerClass.isEmpty())
        ? FieldConfig.TEXT_INDEX_DEFAULT_LUCENE_ANALYZER_CLASS : luceneAnalyzerClass;

    // Note that we cannot depend on jackson's default behavior to automatically coerce the comma delimited args to
    // List<String>. This is because the args may contain comma and other special characters such as space. Therefore,
    // we use our own csv parser to parse the values directly when the input is a String.
    // However, when round-tripping (serializing then deserializing), Jackson may produce a List<String> directly,
    // so we also handle that case.
    _luceneAnalyzerClassArgs = parseToList(luceneAnalyzerClassArgs, true, false);
    _luceneAnalyzerClassArgTypes = parseToList(luceneAnalyzerClassArgTypes, false, true);
    _luceneQueryParserClass = luceneQueryParserClass == null
        ? FieldConfig.TEXT_INDEX_DEFAULT_LUCENE_QUERY_PARSER_CLASS : luceneQueryParserClass;
    _enablePrefixSuffixMatchingInPhraseQueries =
        enablePrefixSuffixMatchingInPhraseQueries == null ? LUCENE_INDEX_ENABLE_PREFIX_SUFFIX_MATCH_IN_PHRASE_SEARCH
            : enablePrefixSuffixMatchingInPhraseQueries;
    _reuseMutableIndex = reuseMutableIndex == null ? LUCENE_INDEX_REUSE_MUTABLE_INDEX : reuseMutableIndex;
    _luceneNRTCachingDirectoryMaxBufferSizeMB =
        luceneNRTCachingDirectoryMaxBufferSizeMB == null ? LUCENE_INDEX_NRT_CACHING_DIRECTORY_MAX_BUFFER_SIZE_MB
            : luceneNRTCachingDirectoryMaxBufferSizeMB;
    _useLogByteSizeMergePolicy = useLogByteSizeMergePolicy == null ? LUCENE_USE_LOG_BYTE_SIZE_MERGE_POLICY
        : useLogByteSizeMergePolicy;
    _docIdTranslatorMode = docIdTranslatorMode == null ? LUCENE_TRANSLATOR_MODE : docIdTranslatorMode;
    _caseSensitive = caseSensitive == null ? LUCENE_INDEX_DEFAULT_CASE_SENSITIVE_INDEX : caseSensitive;
    _storeInSegmentFile = storeInSegmentFile == null ? LUCENE_INDEX_DEFAULT_STORE_IN_SEGMENT_FILE : storeInSegmentFile;
    if (termPostingsCacheBytes < 0) {
      throw new IllegalArgumentException("termPostingsCacheBytes must be nonnegative");
    }
    _termPostingsCacheBytes = termPostingsCacheBytes;
    _buildOnDictionary = buildOnDictionary == null ? LUCENE_INDEX_DEFAULT_BUILD_ON_DICTIONARY : buildOnDictionary;
  }

  /// Parses the input value to a List of Strings.
  /// Handles both String (CSV format) and List<String> (from JSON array) inputs.
  /// This enables proper round-trip serialization/deserialization since the getter returns List<String>
  /// which Jackson serializes as a JSON array, but the original input format was CSV string.
  ///
  /// @param value the input value (can be String, List, or null)
  /// @param escapeComma if true, don't split on escaped commas when parsing String
  /// @param trim whether to trim each value
  /// @return parsed list of strings, empty list if input is null or empty
  @SuppressWarnings("unchecked")
  private static List<String> parseToList(final @Nullable Object value, final boolean escapeComma, final boolean trim) {
    if (value == null) {
      return List.of();
    }
    if (value instanceof List) {
      final List<?> list = (List<?>) value;
      if (list.isEmpty()) {
        return List.of();
      }
      // Convert each element to String and optionally trim
      final List<String> result = new ArrayList<>();
      for (final Object item : list) {
        final String strItem = item == null ? "" : item.toString();
        result.add(trim ? strItem.trim() : strItem);
      }
      return result;
    }
    // String or other types - use CSV parser
    return CsvParser.parse(value.toString(), escapeComma, trim);
  }

  @Nullable
  public Object getRawValueForTextIndex() {
    return _rawValueForTextIndex;
  }

  /// Whether Lucene query result cache should be enabled.
  ///
  /// While it helps a lot with performance for repeated queries, on the downside it causes heap issues.
  public boolean isEnableQueryCache() {
    return _enableQueryCache;
  }

  public boolean isUseANDForMultiTermQueries() {
    return _useANDForMultiTermQueries;
  }

  public List<String> getStopWordsInclude() {
    return _stopWordsInclude;
  }

  public List<String> getStopWordsExclude() {
    return _stopWordsExclude;
  }

  /// Whether Lucene IndexWriter uses compound file format. Improves indexing speed but may cause file descriptor issues
  public boolean isLuceneUseCompoundFile() {
    return _luceneUseCompoundFile;
  }

  /// Lucene buffer size. Helps with indexing speed but may cause heap issues
  public int getLuceneMaxBufferSizeMB() {
    return _luceneMaxBufferSizeMB;
  }

  /// Lucene analyzer fully qualified class name specifying which analyzer class to use for indexing
  public String getLuceneAnalyzerClass() {
    return _luceneAnalyzerClass;
  }

  /// Lucene analyzer arguments in String type. At runtime, the string representation are best-effort coerced into the
  /// proper type with the fully-qualified value type specified in luceneAnalyzerClassArgTypes
  public List<String> getLuceneAnalyzerClassArgs() {
    return _luceneAnalyzerClassArgs;
  }

  /// Lucene analyzer fully qualified argument value types for each argument. At runtime, the values specified in the
  /// luceneAnalyserClassArgs (string representation) are best-effort coerced into the specified value type.
  public List<String> getLuceneAnalyzerClassArgTypes() {
    return _luceneAnalyzerClassArgTypes;
  }

  /// Lucene query parser fully qualified class name specifying which lucene query parser class to use for query parsing
  public String getLuceneQueryParserClass() {
    return _luceneQueryParserClass;
  }

  /// Whether to enable prefix and suffix wildcard term matching (i.e., .\*value for prefix and value.\* for suffix
  /// term matching) in a phrase query. By default, Pinot today treats .\* in a phrase query like ".\*value str1
  /// value.\*"
  /// as literal. If this flag is enabled, .\*value will be treated as suffix matching and value.\* will be treated as
  /// prefix matching.
  public boolean isEnablePrefixSuffixMatchingInPhraseQueries() {
    return _enablePrefixSuffixMatchingInPhraseQueries;
  }

  public boolean isReuseMutableIndex() {
    return _reuseMutableIndex;
  }

  public boolean isUseLogByteSizeMergePolicy() {
    return _useLogByteSizeMergePolicy;
  }

  public DocIdTranslatorMode getDocIdTranslatorMode() {
    return _docIdTranslatorMode;
  }

  public int getLuceneNRTCachingDirectoryMaxBufferSizeMB() {
    return _luceneNRTCachingDirectoryMaxBufferSizeMB;
  }

  public boolean isCaseSensitive() {
    return _caseSensitive;
  }

  /// Whether to store text index in segment file and cleanup the directory structure.
  /// @return true if text index should be stored in segment file and directory cleaned up,
  ///         false to keep directory structure
  public boolean isStoreInSegmentFile() {
    return _storeInSegmentFile;
  }

  /// Maximum bytes of immutable, single-term postings retained per segment and field.
  /// A zero budget uses the original Lucene path.
  public int getTermPostingsCacheBytes() {
    return _termPostingsCacheBytes;
  }

  /// Whether the Lucene text index is built over the column's dictionary (one document per distinct value)
  /// instead of one document per row. Lucene document ids are translated to dictionary ids. `TEXT_MATCH` returns
  /// matching dictIds that are resolved to docIds through the dictionary-based filter operators. Requires a
  /// dictionary-encoded single-value STRING column and is only applied to immutable segments. Defaults to false.
  /// Dictionary-mode filters honor query null handling like other dictionary predicates.
  /// For unsorted columns, pair this option with an inverted index to resolve matching dictionary ids to rows
  /// efficiently. Without a suitable index, `TEXT_MATCH` scans the column's forward index.
  /// Enable only after all servers support dictionary-based text indexes. Before downgrading to an older server,
  /// disable this option and rebuild every dictionary-based text index: older readers interpret dictionary ids as
  /// document ids and can silently return incorrect matches.
  public boolean isBuildOnDictionary() {
    return _buildOnDictionary;
  }

  public static abstract class AbstractBuilder {
    @Nullable
    protected Object _rawValueForTextIndex;
    protected boolean _enableQueryCache = false;
    protected boolean _useANDForMultiTermQueries = LUCENE_INDEX_DEFAULT_USE_AND_FOR_MULTI_TERM_QUERIES;
    protected List<String> _stopWordsInclude = new ArrayList<>();
    protected List<String> _stopWordsExclude = new ArrayList<>();
    protected boolean _luceneUseCompoundFile = LUCENE_INDEX_DEFAULT_USE_COMPOUND_FILE;
    protected int _luceneMaxBufferSizeMB = LUCENE_INDEX_DEFAULT_MAX_BUFFER_SIZE_MB;
    protected String _luceneAnalyzerClass = FieldConfig.TEXT_INDEX_DEFAULT_LUCENE_ANALYZER_CLASS;
    protected List<String> _luceneAnalyzerClassArgs = new ArrayList<>();
    protected List<String> _luceneAnalyzerClassArgTypes = new ArrayList<>();
    protected String _luceneQueryParserClass = FieldConfig.TEXT_INDEX_DEFAULT_LUCENE_QUERY_PARSER_CLASS;
    protected boolean _enablePrefixSuffixMatchingInPhraseQueries =
        LUCENE_INDEX_ENABLE_PREFIX_SUFFIX_MATCH_IN_PHRASE_SEARCH;
    protected boolean _reuseMutableIndex = LUCENE_INDEX_REUSE_MUTABLE_INDEX;
    protected int _luceneNRTCachingDirectoryMaxBufferSizeMB = LUCENE_INDEX_NRT_CACHING_DIRECTORY_MAX_BUFFER_SIZE_MB;
    protected boolean _useLogByteSizeMergePolicy = LUCENE_USE_LOG_BYTE_SIZE_MERGE_POLICY;
    @Nullable
    protected DocIdTranslatorMode _docIdTranslatorMode = LUCENE_TRANSLATOR_MODE;
    protected boolean _caseSensitive = LUCENE_INDEX_DEFAULT_CASE_SENSITIVE_INDEX;
    protected boolean _storeInSegmentFile = LUCENE_INDEX_DEFAULT_STORE_IN_SEGMENT_FILE;
    protected int _termPostingsCacheBytes;
    protected boolean _buildOnDictionary = LUCENE_INDEX_DEFAULT_BUILD_ON_DICTIONARY;

    public AbstractBuilder() {
    }

    public AbstractBuilder(TextIndexConfig other) {
      _enableQueryCache = other._enableQueryCache;
      _useANDForMultiTermQueries = other._useANDForMultiTermQueries;
      _stopWordsInclude =
          other._stopWordsInclude == null ? new ArrayList<>() : new ArrayList<>(other._stopWordsInclude);
      _stopWordsExclude =
          other._stopWordsExclude == null ? new ArrayList<>() : new ArrayList<>(other._stopWordsExclude);
      _luceneUseCompoundFile = other._luceneUseCompoundFile;
      _luceneMaxBufferSizeMB = other._luceneMaxBufferSizeMB;
      _luceneAnalyzerClass = other._luceneAnalyzerClass;
      _luceneAnalyzerClassArgs = other._luceneAnalyzerClassArgs;
      _luceneAnalyzerClassArgTypes = other._luceneAnalyzerClassArgTypes;
      _luceneQueryParserClass = other._luceneQueryParserClass;
      _enablePrefixSuffixMatchingInPhraseQueries = other._enablePrefixSuffixMatchingInPhraseQueries;
      _reuseMutableIndex = other._reuseMutableIndex;
      _luceneNRTCachingDirectoryMaxBufferSizeMB = other._luceneNRTCachingDirectoryMaxBufferSizeMB;
      _useLogByteSizeMergePolicy = other._useLogByteSizeMergePolicy;
      _docIdTranslatorMode = other._docIdTranslatorMode;
      _caseSensitive = other._caseSensitive;
      _storeInSegmentFile = other._storeInSegmentFile;
      _buildOnDictionary = other._buildOnDictionary;
      _termPostingsCacheBytes = other._termPostingsCacheBytes;
    }

    public TextIndexConfig build() {
      return new TextIndexConfig(false, _rawValueForTextIndex, _enableQueryCache, _useANDForMultiTermQueries,
          _stopWordsInclude, _stopWordsExclude, _luceneUseCompoundFile, _luceneMaxBufferSizeMB, _luceneAnalyzerClass,
          CsvParser.serialize(_luceneAnalyzerClassArgs, true, false),
          CsvParser.serialize(_luceneAnalyzerClassArgTypes, true, false),
          _luceneQueryParserClass, _enablePrefixSuffixMatchingInPhraseQueries, _reuseMutableIndex,
          _luceneNRTCachingDirectoryMaxBufferSizeMB, _useLogByteSizeMergePolicy, _docIdTranslatorMode, _caseSensitive,
          _storeInSegmentFile, _buildOnDictionary, _termPostingsCacheBytes);
    }

    public AbstractBuilder withTermPostingsCacheBytes(int bytes) {
      _termPostingsCacheBytes = bytes;
      return this;
    }

    public abstract AbstractBuilder withProperties(@Nullable Map<String, String> textIndexProperties);

    public AbstractBuilder withRawValueForTextIndex(@Nullable Object rawValueForTextIndex) {
      _rawValueForTextIndex = rawValueForTextIndex;
      return this;
    }

    public AbstractBuilder withUseANDForMultiTermQueries(boolean useANDForMultiTermQueries) {
      _useANDForMultiTermQueries = useANDForMultiTermQueries;
      return this;
    }

    public AbstractBuilder withStopWordsInclude(List<String> stopWordsInclude) {
      _stopWordsInclude = stopWordsInclude;
      return this;
    }

    public AbstractBuilder withStopWordsExclude(List<String> stopWordsExclude) {
      _stopWordsExclude = stopWordsExclude;
      return this;
    }

    public AbstractBuilder withLuceneUseCompoundFile(boolean useCompoundFile) {
      _luceneUseCompoundFile = useCompoundFile;
      return this;
    }

    public AbstractBuilder withLuceneMaxBufferSizeMB(int maxBufferSizeMB) {
      _luceneMaxBufferSizeMB = maxBufferSizeMB;
      return this;
    }

    public AbstractBuilder withLuceneAnalyzerClass(String luceneAnalyzerClass) {
      _luceneAnalyzerClass = luceneAnalyzerClass;
      return this;
    }

    public AbstractBuilder withLuceneAnalyzerClassArgs(String luceneAnalyzerClassArgs) {
      _luceneAnalyzerClassArgs = CsvParser.parse(luceneAnalyzerClassArgs, true, false);
      return this;
    }

    public AbstractBuilder withLuceneAnalyzerClassArgs(List<String> luceneAnalyzerClassArgs) {
      _luceneAnalyzerClassArgs = luceneAnalyzerClassArgs;
      return this;
    }

    public AbstractBuilder withLuceneAnalyzerClassArgTypes(String luceneAnalyzerClassArgTypes) {
      _luceneAnalyzerClassArgTypes = CsvParser.parse(luceneAnalyzerClassArgTypes, false, true);
      return this;
    }

    public AbstractBuilder withLuceneAnalyzerClassArgTypes(List<String> luceneAnalyzerClassArgTypes) {
      _luceneAnalyzerClassArgTypes = luceneAnalyzerClassArgTypes;
      return this;
    }

    public AbstractBuilder withLuceneQueryParserClass(String luceneQueryParserClass) {
      _luceneQueryParserClass = luceneQueryParserClass;
      return this;
    }

    public AbstractBuilder withEnablePrefixSuffixMatchingInPhraseQueries(
        boolean enablePrefixSuffixMatchingInPhraseQueries) {
      _enablePrefixSuffixMatchingInPhraseQueries = enablePrefixSuffixMatchingInPhraseQueries;
      return this;
    }

    public AbstractBuilder withReuseMutableIndex(boolean reuseMutableIndex) {
      _reuseMutableIndex = reuseMutableIndex;
      return this;
    }

    public AbstractBuilder withLuceneNRTCachingDirectoryMaxBufferSizeMB(int luceneNRTCachingDirectoryMaxBufferSizeMB) {
      _luceneNRTCachingDirectoryMaxBufferSizeMB = luceneNRTCachingDirectoryMaxBufferSizeMB;
      return this;
    }

    public AbstractBuilder withUseLogByteSizeMergePolicy(boolean useLogByteSizeMergePolicy) {
      _useLogByteSizeMergePolicy = useLogByteSizeMergePolicy;
      return this;
    }

    public AbstractBuilder withDocIdTranslatorMode(String mode) {
      _docIdTranslatorMode = DocIdTranslatorMode.of(mode);
      return this;
    }

    public AbstractBuilder withCaseSensitive(boolean caseSensitive) {
      _caseSensitive = caseSensitive;
      return this;
    }

    public AbstractBuilder withStoreInSegmentFile(boolean storeInSegmentFile) {
      _storeInSegmentFile = storeInSegmentFile;
      return this;
    }

    public AbstractBuilder withBuildOnDictionary(boolean buildOnDictionary) {
      _buildOnDictionary = buildOnDictionary;
      return this;
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    if (!super.equals(o)) {
      return false;
    }
    TextIndexConfig that = (TextIndexConfig) o;
    return _enableQueryCache == that._enableQueryCache
        && _useANDForMultiTermQueries == that._useANDForMultiTermQueries
        && _luceneUseCompoundFile == that._luceneUseCompoundFile
        && _luceneMaxBufferSizeMB == that._luceneMaxBufferSizeMB
        && _enablePrefixSuffixMatchingInPhraseQueries == that._enablePrefixSuffixMatchingInPhraseQueries
        && _reuseMutableIndex == that._reuseMutableIndex
        && _useLogByteSizeMergePolicy == that._useLogByteSizeMergePolicy
        && _docIdTranslatorMode == that._docIdTranslatorMode
        && _luceneNRTCachingDirectoryMaxBufferSizeMB == that._luceneNRTCachingDirectoryMaxBufferSizeMB
        && Objects.equals(_rawValueForTextIndex, that._rawValueForTextIndex)
        && Objects.equals(_stopWordsInclude, that._stopWordsInclude)
        && Objects.equals(_stopWordsExclude, that._stopWordsExclude)
        && Objects.equals(_luceneAnalyzerClass, that._luceneAnalyzerClass)
        && Objects.equals(_luceneAnalyzerClassArgs, that._luceneAnalyzerClassArgs)
        && Objects.equals(_luceneAnalyzerClassArgTypes, that._luceneAnalyzerClassArgTypes)
        && Objects.equals(_luceneQueryParserClass, that._luceneQueryParserClass)
        && _caseSensitive == that._caseSensitive && _storeInSegmentFile == that._storeInSegmentFile
        && _buildOnDictionary == that._buildOnDictionary && _termPostingsCacheBytes == that._termPostingsCacheBytes;
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), _rawValueForTextIndex, _enableQueryCache, _useANDForMultiTermQueries,
        _stopWordsInclude, _stopWordsExclude, _luceneUseCompoundFile,
        _luceneMaxBufferSizeMB, _luceneAnalyzerClass, _luceneAnalyzerClassArgs, _luceneAnalyzerClassArgTypes,
        _luceneQueryParserClass, _enablePrefixSuffixMatchingInPhraseQueries, _reuseMutableIndex,
        _luceneNRTCachingDirectoryMaxBufferSizeMB, _useLogByteSizeMergePolicy, _docIdTranslatorMode, _caseSensitive,
        _storeInSegmentFile, _buildOnDictionary, _termPostingsCacheBytes);
  }

  public static boolean isProperty(String prop) {
    return PROPERTY_NAMES.contains(prop);
  }
}
