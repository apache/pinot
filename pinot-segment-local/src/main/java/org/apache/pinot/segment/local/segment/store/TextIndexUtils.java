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
package org.apache.pinot.segment.local.segment.store;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.Configuration;
import org.apache.commons.configuration2.MapConfiguration;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.commons.io.FileUtils;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.CharArraySet;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.MultiDocValues;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.StoredFieldVisitor;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.queryparser.classic.QueryParserBase;
import org.apache.lucene.queryparser.complexPhrase.ComplexPhraseQueryParser;
import org.apache.lucene.search.IndexSearcher;
import org.apache.pinot.segment.local.segment.creator.impl.text.LuceneTextIndexCreator;
import org.apache.pinot.segment.local.segment.index.readers.text.LuceneTextIndexBufferReader;
import org.apache.pinot.segment.local.segment.index.readers.text.MultiColumnLuceneTextIndexReader;
import org.apache.pinot.segment.local.segment.index.text.CaseAwareStandardAnalyzer;
import org.apache.pinot.segment.local.segment.index.text.TextIndexConfigBuilder;
import org.apache.pinot.segment.local.segment.index.text.lucene.parsers.BoundedRegexpQueryParser;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.V1Constants.Indexes;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.segment.spi.store.SegmentDirectory;
import org.apache.pinot.spi.config.provider.PinotClusterConfigChangeListener;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.env.CommonsConfigurationUtils;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.PinotReflectionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class TextIndexUtils {
  private static final Logger LOGGER = LoggerFactory.getLogger(TextIndexUtils.class);

  private TextIndexUtils() {
  }

  /// Configuration change listener for Lucene max clause count.
  /// This allows updating the max clause count dynamically without server restart.
  public static class LuceneMaxClauseCountConfigChangeListener implements PinotClusterConfigChangeListener {
    @Override
    public void onChange(Set<String> changedConfigs, Map<String, String> clusterConfigs) {
      if (!changedConfigs.contains(CommonConstants.Lucene.CONFIG_OF_LUCENE_MAX_CLAUSE_COUNT)) {
        return;
      }
      String maxClauseCountStr = clusterConfigs.get(CommonConstants.Lucene.CONFIG_OF_LUCENE_MAX_CLAUSE_COUNT);
      if (maxClauseCountStr != null) {
        try {
          int newMaxClauseCount = Integer.parseInt(maxClauseCountStr);
          // Update the static default for all new IndexSearcher instances
          IndexSearcher.setMaxClauseCount(newMaxClauseCount);
          LOGGER.info("Updated Lucene max clause count to: {} from cluster config", newMaxClauseCount);
        } catch (NumberFormatException e) {
          LOGGER.warn("Invalid max clause count value in cluster config: {}, keeping current value", maxClauseCountStr);
        }
      } else {
        // Reset to default if config is removed
        int defaultMaxClauseCount = CommonConstants.Lucene.DEFAULT_LUCENE_MAX_CLAUSE_COUNT;
        IndexSearcher.setMaxClauseCount(defaultMaxClauseCount);
        LOGGER.info("Reset Lucene max clause count to default: {} from cluster config", defaultMaxClauseCount);
      }
    }
  }

  /// Reads the actual Pinot ids after Lucene merges and sorting, optionally remapping mutable ids during conversion.
  /// Doc values avoid stored-field decompression. Mutable indexes contain only the stored field; older immutable
  /// indexes and documents without doc values also use the per-document stored-field fallback.
  /// Returns whether the final mapping is the identity mapping.
  public static boolean fillDocIdMapping(IndexReader indexReader, PinotDataBuffer buffer, int numDocs,
      @Nullable int[] mutableToImmutableDocIdMap)
      throws IOException {
    NumericDocValues pinotDocIdValues =
        MultiDocValues.getNumericValues(indexReader, LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME);
    if (pinotDocIdValues == null) {
      // A TEXT column named PinotDocID uses the alternate numeric field to avoid a field-schema collision.
      pinotDocIdValues =
          MultiDocValues.getNumericValues(indexReader, LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME);
    }
    StoredPinotDocIdReader storedDocIds = null;
    boolean isIdentityMapping = true;
    for (int luceneDocId = 0; luceneDocId < numDocs; luceneDocId++) {
      int pinotDocId;
      if (pinotDocIdValues != null && pinotDocIdValues.advanceExact(luceneDocId)) {
        pinotDocId = Math.toIntExact(pinotDocIdValues.longValue());
      } else {
        if (storedDocIds == null) {
          storedDocIds = new StoredPinotDocIdReader(indexReader.storedFields());
        }
        pinotDocId = storedDocIds.getPinotDocId(luceneDocId);
      }
      if (mutableToImmutableDocIdMap != null) {
        // Conversion can reorder Pinot rows independently of Lucene's own document order.
        pinotDocId = mutableToImmutableDocIdMap[pinotDocId];
      }
      isIdentityMapping &= luceneDocId == pinotDocId;
      buffer.putInt((long) luceneDocId * Integer.BYTES, pinotDocId);
    }
    return isIdentityMapping;
  }

  /// Reads only the stored Pinot document id. Each search thread owns its reader and visitor state.
  public static final class StoredPinotDocIdReader extends StoredFieldVisitor {
    private final StoredFields _storedFields;
    private int _pinotDocId;

    public StoredPinotDocIdReader(StoredFields storedFields) {
      _storedFields = storedFields;
    }

    public int getPinotDocId(int luceneDocId)
        throws IOException {
      _pinotDocId = Integer.MIN_VALUE;
      _storedFields.document(luceneDocId, this);
      if (_pinotDocId == Integer.MIN_VALUE) {
        throw new IOException("Missing Pinot document id for Lucene document: " + luceneDocId);
      }
      return _pinotDocId;
    }

    @Override
    public Status needsField(FieldInfo fieldInfo) {
      return LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME.equals(fieldInfo.name) ? Status.YES : Status.NO;
    }

    @Override
    public void intField(FieldInfo fieldInfo, int value) {
      _pinotDocId = value;
    }

    @Override
    public void stringField(FieldInfo fieldInfo, String value) {
      _pinotDocId = Integer.parseInt(value);
    }
  }

  public static void cleanupTextIndex(File segDir, String column) {
    // Remove the lucene index file and potentially the docId mapping file.
    File luceneIndexFile = new File(segDir, column + Indexes.LUCENE_TEXT_INDEX_FILE_EXTENSION);
    FileUtils.deleteQuietly(luceneIndexFile);
    File luceneMappingFile = new File(segDir, column + Indexes.LUCENE_TEXT_INDEX_DOCID_MAPPING_FILE_EXTENSION);
    FileUtils.deleteQuietly(luceneMappingFile);
    File luceneV9IndexFile = new File(segDir, column + Indexes.LUCENE_V9_TEXT_INDEX_FILE_EXTENSION);
    FileUtils.deleteQuietly(luceneV9IndexFile);
    File luceneV99IndexFile = new File(segDir, column + Indexes.LUCENE_V99_TEXT_INDEX_FILE_EXTENSION);
    FileUtils.deleteQuietly(luceneV99IndexFile);
    File luceneV912IndexFile = new File(segDir, column + Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
    FileUtils.deleteQuietly(luceneV912IndexFile);
    File luceneV9MappingFile = new File(segDir, column + Indexes.LUCENE_TEXT_INDEX_DOCID_MAPPING_FILE_EXTENSION);
    FileUtils.deleteQuietly(luceneV9MappingFile);

    // Remove the native index file
    File nativeIndexFile = new File(segDir, column + Indexes.DEPRECATED_NATIVE_TEXT_INDEX_FILE_EXTENSION);
    FileUtils.deleteQuietly(nativeIndexFile);
  }

  public static boolean hasTextIndex(File segDir, String column) {
    //@formatter:off
    return new File(segDir, column + Indexes.LUCENE_TEXT_INDEX_FILE_EXTENSION).exists()
        || new File(segDir, column + Indexes.LUCENE_V9_TEXT_INDEX_FILE_EXTENSION).exists()
        || new File(segDir, column + Indexes.LUCENE_V99_TEXT_INDEX_FILE_EXTENSION).exists()
        || new File(segDir, column + Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION).exists();
    //@formatter:on
  }

  /// Returns a v3 packed text entry, or null only when the store reports that the entry is absent.
  /// Other store failures propagate. The returned buffer remains owned by the segment directory.
  @Nullable
  public static PinotDataBuffer getConsolidatedTextEntry(SegmentDirectory.Reader reader, String column)
      throws IOException {
    try {
      return reader.getIndexFor(column, StandardIndexes.text());
    } catch (RuntimeException e) {
      String message = e.getMessage();
      if (message != null && message.startsWith(SingleFileIndexDirectory.INDEX_NOT_FOUND_MESSAGE_PREFIX)) {
        return null;
      }
      throw e;
    }
  }

  /// Bulk form of [#hasTextIndex]: which of `columns` have a Lucene text index in `segDir`.
  ///
  /// Prefer this over calling [#hasTextIndex] in a loop over a segment's columns. It lists the
  /// directory once rather than performing `columns × extensions` existence probes. Finding
  /// `<column><extension>` in the listing is equivalent to that path existing, so the answer is the
  /// same.
  ///
  /// A null `segDir` means the segment is not backed by a local directory and therefore not supports sidecar index.
  public static Set<String> getColumnsWithTextIndex(@Nullable File segDir, Collection<String> columns) {
    if (segDir == null) {
      return Set.of();
    }
    Set<String> entries = listEntryNames(segDir);
    Set<String> columnsWithIndex = new HashSet<>();
    for (String column : columns) {
      if (entries.contains(column + Indexes.LUCENE_TEXT_INDEX_FILE_EXTENSION)
          || entries.contains(column + Indexes.LUCENE_V9_TEXT_INDEX_FILE_EXTENSION)
          || entries.contains(column + Indexes.LUCENE_V99_TEXT_INDEX_FILE_EXTENSION)
          || entries.contains(column + Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION)) {
        columnsWithIndex.add(column);
      }
    }
    return columnsWithIndex;
  }

  /// Which of `columns` still have a deprecated native text index file in `segDir`.
  ///
  /// Listing-based for the same reason as [#getColumnsWithTextIndex]: the caller asks this for every
  /// column of a segment on every reload check, including the overwhelmingly common case where no
  /// column has ever had a native text index.
  ///
  /// A null `segDir` means the segment is not backed by a local directory and therefore not supports sidecar index.
  public static Set<String> getColumnsWithLegacyNativeTextIndex(@Nullable File segDir, Collection<String> columns) {
    if (segDir == null) {
      return Set.of();
    }
    Set<String> entries = listEntryNames(segDir);
    Set<String> columnsWithIndex = new HashSet<>();
    for (String column : columns) {
      if (entries.contains(column + Indexes.DEPRECATED_NATIVE_TEXT_INDEX_FILE_EXTENSION)) {
        columnsWithIndex.add(column);
      }
    }
    return columnsWithIndex;
  }

  /// Names of the entries directly inside `dir`, files and directories alike (a Lucene text index is
  /// a directory), or empty when it cannot be listed.
  private static Set<String> listEntryNames(File dir) {
    String[] names = dir.list();
    return names == null ? Set.of() : new HashSet<>(Arrays.asList(names));
  }

  public static List<String> extractStopWordsInclude(String colName,
      Map<String, Map<String, String>> columnProperties) {
    return extractStopWordsInclude(columnProperties.getOrDefault(colName, null));
  }

  public static List<String> extractStopWordsExclude(String colName,
      Map<String, Map<String, String>> columnProperties) {
    return extractStopWordsExclude(columnProperties.getOrDefault(colName, null));
  }

  public static List<String> extractStopWordsInclude(Map<String, String> columnProperty) {
    return parseEntryAsString(columnProperty, FieldConfig.TEXT_INDEX_STOP_WORD_INCLUDE_KEY);
  }

  public static List<String> extractStopWordsExclude(Map<String, String> columnProperty) {
    return parseEntryAsString(columnProperty, FieldConfig.TEXT_INDEX_STOP_WORD_EXCLUDE_KEY);
  }

  public static List<String> parseEntryAsString(@Nullable Map<String, String> columnProperties, String stopWordKey) {
    if (columnProperties == null) {
      return List.of();
    }
    String includeWords = columnProperties.get(stopWordKey);
    if (includeWords == null) {
      includeWords = "";
    }
    return Arrays.stream(includeWords.split(FieldConfig.TEXT_INDEX_STOP_WORD_SEPERATOR))
        .map(String::trim)
        .collect(Collectors.toList());
  }

  /// Retrieves the Lucene Analyzer class instance via reflection from the fully qualified class name of the text
  /// config.
  /// If the class name is not specified in the config, the default StandardAnalyzer is instantiated.
  ///
  /// @param config Pinot TextIndexConfig to fetch the configuration from
  /// @return Lucene Analyzer class instance
  /// @throws ReflectiveOperationException if instantiation via reflection fails
  public static Analyzer getAnalyzer(TextIndexConfig config)
      throws ReflectiveOperationException {
    String analyzerClassName = config.getLuceneAnalyzerClass();
    List<String> analyzerClassArgs = config.getLuceneAnalyzerClassArgs();
    List<String> analyzerClassArgTypes = config.getLuceneAnalyzerClassArgTypes();

    if (null == analyzerClassName || analyzerClassName.isEmpty()
        || ((analyzerClassName.equals(CaseAwareStandardAnalyzer.class.getName())
        || analyzerClassName.equals(StandardAnalyzer.class.getName()))
        && analyzerClassArgs.isEmpty() && analyzerClassArgTypes.isEmpty())) {
      // When there is no analyzer defined, or when StandardAnalyzer (default) is used without arguments,
      // use existing logic to obtain an instance of StandardAnalyzer with customized stop words
      return TextIndexUtils.getStandardAnalyzerWithCustomizedStopWords(
          config.getStopWordsInclude(), config.getStopWordsExclude(), config.isCaseSensitive());
    }

    return getCustomAnalyzer(analyzerClassArgs, analyzerClassArgTypes, analyzerClassName);
  }

  /// Retrieves the Lucene Analyzer class instance via reflection from the fully qualified class name of the text
  /// config.
  /// If the class name is not specified in the config, the default StandardAnalyzer is instantiated.
  ///
  /// @param config Pinot TextIndexConfig to fetch the configuration from
  /// @param override column-specific configuration that overrides the shared configuration
  /// @return Lucene Analyzer class instance
  /// @throws ReflectiveOperationException if instantiation via reflection fails
  public static Analyzer getAnalyzer(TextIndexConfig config, MultiColumnLuceneTextIndexReader.ColumnConfig override)
      throws ReflectiveOperationException {
    String luceneAnalyzerClassName = firstNotNull(override.getLuceneAnalyzerClass(), config.getLuceneAnalyzerClass());
    List<String> luceneAnalyzerClassArgs =
        firstNotNull(override.getLuceneAnalyzerClassArgs(), config.getLuceneAnalyzerClassArgs());
    List<String> luceneAnalyzerClassArgTypes =
        firstNotNull(override.getLuceneAnalyzerClassArgTypes(), config.getLuceneAnalyzerClassArgTypes());

    if (null == luceneAnalyzerClassName || luceneAnalyzerClassName.isEmpty()
        || ((luceneAnalyzerClassName.equals(CaseAwareStandardAnalyzer.class.getName())
        || luceneAnalyzerClassName.equals(StandardAnalyzer.class.getName()))
        && luceneAnalyzerClassArgs.isEmpty() && luceneAnalyzerClassArgTypes.isEmpty())) {
      // When there is no analyzer defined, or when StandardAnalyzer (default) is used without arguments,
      // use existing logic to obtain an instance of StandardAnalyzer with customized stop words
      List<String> stopWordsInclude = firstNotNull(override.getStopWordsInclude(), config.getStopWordsInclude());
      List<String> stopWordsExclude = firstNotNull(override.getStopWordsExclude(), config.getStopWordsExclude());
      Boolean isCaseSensitive = firstNotNull(override.isCaseSensitive(), config.isCaseSensitive());
      return TextIndexUtils.getStandardAnalyzerWithCustomizedStopWords(
          stopWordsInclude, stopWordsExclude, isCaseSensitive);
    }

    return getCustomAnalyzer(luceneAnalyzerClassArgs, luceneAnalyzerClassArgTypes, luceneAnalyzerClassName);
  }

  private static Analyzer getCustomAnalyzer(List<String> luceneAnalyzerClassArgs,
      List<String> luceneAnalyzerClassArgTypes,
      String luceneAnalyzerClassName)
      throws ReflectiveOperationException {
    // Custom analyzer + custom configs via reflection
    if (luceneAnalyzerClassArgs.size() != luceneAnalyzerClassArgTypes.size()) {
      throw new ReflectiveOperationException("Mismatch of the number of analyzer arguments and arguments types.");
    }

    // Generate args type list
    List<Class<?>> argClasses = new ArrayList<>();
    for (String argType : luceneAnalyzerClassArgTypes) {
      argClasses.add(parseSupportedTypes(argType));
    }

    // Best effort coercion to the analyzer argument type
    // Note only a subset of class types is supported, unsupported ones can be added in the future
    List<Object> argValues = new ArrayList<>();
    for (int i = 0; i < luceneAnalyzerClassArgs.size(); i++) {
      argValues.add(parseSupportedTypeValues(luceneAnalyzerClassArgs.get(i), argClasses.get(i)));
    }

    Class<? extends Analyzer> luceneAnalyzerClass;
    try {
      luceneAnalyzerClass = PinotReflectionUtils.loadClassWithoutInitializing(luceneAnalyzerClassName, Analyzer.class,
          TextIndexUtils.class.getClassLoader());
    } catch (ClassCastException e) {
      String exceptionMessage = "Custom analyzer must be a child of " + Analyzer.class.getCanonicalName();
      LOGGER.error(exceptionMessage);
      throw new ReflectiveOperationException(exceptionMessage, e);
    }

    return luceneAnalyzerClass.getConstructor(argClasses.toArray(new Class<?>[0]))
        .newInstance(argValues.toArray(new Object[0]));
  }

  private static <T> T firstNotNull(T v1, T v2) {
    if (v1 != null) {
      return v1;
    }

    return v2;
  }

  /// Resolves the supported analyzer constructor argument type names.
  /// @param valueTypeString Fully qualified class name for String or a boxed primitive, or a primitive's TYPE name
  /// @throws ClassNotFoundException when the value type is not supported
  public static Class<?> parseSupportedTypes(String valueTypeString)
      throws ClassNotFoundException {
    return switch (valueTypeString) {
      case "java.lang.String" -> String.class;
      case "java.lang.Byte" -> Byte.class;
      case "java.lang.Short" -> Short.class;
      case "java.lang.Integer" -> Integer.class;
      case "java.lang.Long" -> Long.class;
      case "java.lang.Float" -> Float.class;
      case "java.lang.Double" -> Double.class;
      case "java.lang.Boolean" -> Boolean.class;
      case "java.lang.Character" -> Character.class;
      case "java.lang.Byte.TYPE" -> byte.class;
      case "java.lang.Short.TYPE" -> short.class;
      case "java.lang.Integer.TYPE" -> int.class;
      case "java.lang.Long.TYPE" -> long.class;
      case "java.lang.Float.TYPE" -> float.class;
      case "java.lang.Double.TYPE" -> double.class;
      case "java.lang.Boolean.TYPE" -> boolean.class;
      case "java.lang.Character.TYPE" -> char.class;
      default -> throw new ClassNotFoundException("Unsupported analyzer argument type: " + valueTypeString);
    };
  }

  /// Attempt to coerce string into supported value type
  /// @param stringValue string representation of the value
  /// @param clazz of the value
  /// @return class object of the value, auto-boxed if it is a primitive type
  /// @throws ReflectiveOperationException if value cannot be coerced without ambiguity or encountered unsupported type
  public static Object parseSupportedTypeValues(String stringValue, Class<?> clazz)
      throws ReflectiveOperationException {
    try {
      if (clazz.equals(String.class)) {
        return stringValue;
      } else if (clazz.equals(Byte.class) || clazz.equals(Byte.TYPE)) {
        return Byte.parseByte(stringValue);
      } else if (clazz.equals(Short.class) || clazz.equals(Short.TYPE)) {
        return Short.parseShort(stringValue);
      } else if (clazz.equals(Integer.class) || clazz.equals(Integer.TYPE)) {
        return Integer.parseInt(stringValue);
      } else if (clazz.equals(Long.class) || clazz.equals(Long.TYPE)) {
        return Long.parseLong(stringValue);
      } else if (clazz.equals(Float.class) || clazz.equals(Float.TYPE)) {
        return Float.parseFloat(stringValue);
      } else if (clazz.equals(Double.class) || clazz.equals(Double.TYPE)) {
        return Double.parseDouble(stringValue);
      } else if (clazz.equals(Boolean.class) || clazz.equals(Boolean.TYPE)) {
        // Note we cannot use Boolean.parseBoolean here because it treats "abc" as false which
        // introduces unexpected parsing results. We should validate the input by accepting only
        // true|false in a case-insensitive manner, for all other values, return an exception.
        String lowerCaseStringValue = stringValue.toLowerCase();
        if (lowerCaseStringValue.equals("true")) {
          return true;
        } else if (lowerCaseStringValue.equals("false")) {
          return false;
        }
        throw new ReflectiveOperationException();
      } else if (clazz.equals(Character.class) || clazz.equals(Character.TYPE)) {
        if (stringValue.length() == 1) {
          return stringValue.charAt(0);
        }
        throw new ReflectiveOperationException();
      } else {
        throw new UnsupportedOperationException();
      }
    } catch (NumberFormatException | ReflectiveOperationException ex) {
      String exceptionMessage = "Custom analyzer argument cannot be coerced from "
          + stringValue + " to " + clazz.getName() + " type";
      LOGGER.error(exceptionMessage);
      throw new ReflectiveOperationException(exceptionMessage);
    } catch (UnsupportedOperationException ex) {
      // In the future, consider adding more common serdes for common complex types used within Lucene
      String exceptionMessage = "Custom analyzer argument does not support " + clazz.getName() + " type";
      LOGGER.error(exceptionMessage);
      throw new ReflectiveOperationException(exceptionMessage);
    }
  }

  public static Analyzer getStandardAnalyzerWithCustomizedStopWords(@Nullable List<String> stopWordsInclude,
      @Nullable List<String> stopWordsExclude, boolean isCaseSensitive) {
    HashSet<String> stopWordSet = LuceneTextIndexCreator.getDefaultEnglishStopWordsSet();
    if (stopWordsInclude != null) {
      stopWordSet.addAll(stopWordsInclude);
    }
    if (stopWordsExclude != null) {
      stopWordsExclude.forEach(stopWordSet::remove);
    }
    return new CaseAwareStandardAnalyzer(new CharArraySet(stopWordSet, !isCaseSensitive), isCaseSensitive);
  }

  public static Constructor<QueryParserBase> getQueryParserWithStringAndAnalyzerTypeConstructor(
      String queryParserClassName)
      throws ReflectiveOperationException {
    // Fail-fast if the query parser is specified class is not QueryParseBase class
    Class<?> queryParserClass = Class.forName(queryParserClassName, false, TextIndexUtils.class.getClassLoader());
    if (queryParserClass == QueryParser.class) {
      queryParserClass = BoundedRegexpQueryParser.class;
    } else if (queryParserClass == ComplexPhraseQueryParser.class) {
      queryParserClass = BoundedRegexpQueryParser.ComplexPhrase.class;
    }
    if (!QueryParserBase.class.isAssignableFrom(queryParserClass)) {
      throw new ReflectiveOperationException(
          "The specified lucene query parser class " + queryParserClassName + " is not assignable from "
              + QueryParserBase.class.getName());
    }
    // Fail-fast if the query parser does not have the required constructor used by this class
    try {
      queryParserClass.getConstructor(String.class, Analyzer.class);
    } catch (NoSuchMethodException ex) {
      throw new NoSuchMethodException("The specified lucene query parser class " + queryParserClassName
          + " is not assignable from does not have the required constructor method with parameter type "
          + "[String.class, Analyzer.class]");
    }

    return (Constructor<QueryParserBase>) queryParserClass.getConstructor(String.class, Analyzer.class);
  }

  /// Writes the config to the properties file. Configs saved include luceneAnalyzerClass, luceneAnalyzerClassArgs,
  /// luceneAnalyzerClassArgTypes, and luceneQueryParserClass.
  ///
  /// @param indexDir directory where the properties file is saved
  /// @param config config to write to the properties file
  public static void writeConfigToPropertiesFile(File indexDir, TextIndexConfig config) {
    PropertiesConfiguration properties = new PropertiesConfiguration();
    List<String> escapedLuceneAnalyzerClassArgs = config.getLuceneAnalyzerClassArgs()
        .stream()
        .map(CommonsConfigurationUtils::replaceSpecialCharacterInPropertyValue)
        .collect(Collectors.toList());
    List<String> escapedLuceneAnalyzerClassArgTypes = config.getLuceneAnalyzerClassArgTypes()
        .stream()
        .map(CommonsConfigurationUtils::replaceSpecialCharacterInPropertyValue)
        .collect(Collectors.toList());

    properties.setProperty(FieldConfig.TEXT_INDEX_LUCENE_ANALYZER_CLASS, config.getLuceneAnalyzerClass());
    properties.setProperty(FieldConfig.TEXT_INDEX_LUCENE_ANALYZER_CLASS_ARGS, escapedLuceneAnalyzerClassArgs);
    properties.setProperty(FieldConfig.TEXT_INDEX_LUCENE_ANALYZER_CLASS_ARG_TYPES, escapedLuceneAnalyzerClassArgTypes);
    properties.setProperty(FieldConfig.TEXT_INDEX_LUCENE_QUERY_PARSER_CLASS, config.getLuceneQueryParserClass());
    properties.setProperty(FieldConfig.TEXT_INDEX_LUCENE_DOC_ID_TRANSLATOR_MODE, config.getDocIdTranslatorMode());
    // Persist the build mode so the reader self-describes (a table may hold a mix of dictionary-based and per-row
    // text segments; reads must not depend on the live table config).
    properties.setProperty(FieldConfig.TEXT_INDEX_BUILD_ON_DICTIONARY, config.isBuildOnDictionary());

    File propertiesFile = new File(indexDir, V1Constants.Indexes.LUCENE_TEXT_INDEX_PROPERTIES_FILE);
    CommonsConfigurationUtils.saveToFile(properties, propertiesFile);
  }

  /// Returns an updated TextIndexConfig, overriding the values in the config with the values in the properties file.
  /// The configs overwritten include luceneAnalyzerClass, luceneAnalyzerClassArgs, luceneAnalyzerClassArgTypes,
  /// and luceneQueryParserClass.
  ///
  /// @param file properties file to read from
  /// @param config config to update
  /// @return updated TextIndexConfig
  public static TextIndexConfig getUpdatedConfigFromPropertiesFile(File file, TextIndexConfig config)
      throws ConfigurationException {
    Configuration properties = readTextIndexProperties(file);
    List<String> luceneAnalyzerClassArgs =
        properties.getList(String.class, FieldConfig.TEXT_INDEX_LUCENE_ANALYZER_CLASS_ARGS);
    List<String> luceneAnalyzerClassArgTypes =
        properties.getList(String.class, FieldConfig.TEXT_INDEX_LUCENE_ANALYZER_CLASS_ARG_TYPES);

    List<String> recoveredLuceneAnalyzerClassArgs = luceneAnalyzerClassArgs == null ? new ArrayList<>()
        : luceneAnalyzerClassArgs.stream()
            .map(CommonsConfigurationUtils::recoverSpecialCharacterInPropertyValue)
            .collect(Collectors.toList());

    List<String> recoveredLuceneAnalyzerClassArgTypes = luceneAnalyzerClassArgTypes == null ? new ArrayList<>()
        : luceneAnalyzerClassArgTypes.stream()
            .map(CommonsConfigurationUtils::recoverSpecialCharacterInPropertyValue)
            .collect(Collectors.toList());

    return new TextIndexConfigBuilder(config)
        .withLuceneAnalyzerClass(properties.getString(FieldConfig.TEXT_INDEX_LUCENE_ANALYZER_CLASS))
        .withLuceneAnalyzerClassArgs(recoveredLuceneAnalyzerClassArgs)
        .withLuceneAnalyzerClassArgTypes(recoveredLuceneAnalyzerClassArgTypes)
        .withLuceneQueryParserClass(properties.getString(FieldConfig.TEXT_INDEX_LUCENE_QUERY_PARSER_CLASS))
        .withDocIdTranslatorMode(properties.getString(FieldConfig.TEXT_INDEX_LUCENE_DOC_ID_TRANSLATOR_MODE))
        // The build mode is intrinsic to the segment: default to false when the property is absent (segments written
        // before this feature are always per-row). Must NOT fall back to the live table config, otherwise a per-row
        // segment could be misread as dictionary-based after the flag is flipped on.
        .withBuildOnDictionary(isBuildOnDictionary(properties))
        .build();
  }

  /// Reads persisted properties from a directory-based text index's properties file.
  public static Configuration readTextIndexProperties(File propertiesFile)
      throws ConfigurationException {
    return CommonsConfigurationUtils.fromFile(propertiesFile);
  }

  /// Reads persisted properties from a packed text index. The caller retains ownership of the buffer.
  public static Configuration readTextIndexProperties(PinotDataBuffer buffer, String column)
      throws IOException {
    return new MapConfiguration(LuceneTextIndexBufferReader.extractProperties(buffer, column));
  }

  /// The persisted build mode defaults to per-row for indexes written before the property existed.
  public static boolean isBuildOnDictionary(Configuration properties) {
    return properties.getBoolean(FieldConfig.TEXT_INDEX_BUILD_ON_DICTIONARY, false);
  }
}
