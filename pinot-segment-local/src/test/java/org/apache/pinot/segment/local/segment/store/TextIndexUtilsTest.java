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
import java.lang.reflect.Constructor;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import org.apache.commons.io.FileUtils;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.core.KeywordTokenizer;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.queryparser.classic.QueryParserBase;
import org.apache.pinot.segment.local.segment.index.text.TextIndexConfigBuilder;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.spi.utils.JsonUtils;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class TextIndexUtilsTest {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "TextIndexUtilsTest");
  private static boolean _unrelatedTypeInitialized;
  private static boolean _customAnalyzerInitialized;
  private static boolean _customParserInitialized;

  @Test
  public void testTextIndexClassValidationDoesNotInitializeUnrelatedTypes()
      throws Exception {
    String className = UnrelatedType.class.getName();
    expectThrows(ClassNotFoundException.class, () -> TextIndexUtils.parseSupportedTypes(className));
    assertFalse(_unrelatedTypeInitialized);
    TextIndexConfig config = new TextIndexConfigBuilder().withLuceneAnalyzerClass(className).build();
    expectThrows(ReflectiveOperationException.class, () -> TextIndexUtils.getAnalyzer(config));
    assertFalse(_unrelatedTypeInitialized);
    expectThrows(ReflectiveOperationException.class,
        () -> TextIndexUtils.getQueryParserWithStringAndAnalyzerTypeConstructor(className));
    assertFalse(_unrelatedTypeInitialized);
  }

  private static class UnrelatedType {
    static {
      _unrelatedTypeInitialized = true;
    }
  }

  @Test
  public void testSupportedAnalyzerArgumentTypeNames()
      throws Exception {
    assertSame(TextIndexUtils.parseSupportedTypes(String.class.getName()), String.class);
    for (Class<?> boxedType : List.of(Byte.class, Short.class, Integer.class, Long.class, Float.class, Double.class,
        Boolean.class, Character.class)) {
      String typeName = boxedType.getName();
      assertSame(TextIndexUtils.parseSupportedTypes(typeName), boxedType);
      assertSame(TextIndexUtils.parseSupportedTypes(typeName + ".TYPE"), boxedType.getField("TYPE").get(null));
    }
  }

  @Test
  public void testCustomAnalyzerAndParserInitializeOnConstruction()
      throws Exception {
    TextIndexConfig config = new TextIndexConfigBuilder().withLuceneAnalyzerClass(CustomAnalyzer.class.getName())
        .withLuceneAnalyzerClassArgs(List.of("42")).withLuceneAnalyzerClassArgTypes(List.of("java.lang.Integer.TYPE"))
        .build();
    assertFalse(_customAnalyzerInitialized);
    try (Analyzer analyzer = TextIndexUtils.getAnalyzer(config)) {
      assertTrue(_customAnalyzerInitialized);
      assertEquals(((CustomAnalyzer) analyzer)._value, 42);

      Constructor<QueryParserBase> constructor =
          TextIndexUtils.getQueryParserWithStringAndAnalyzerTypeConstructor(CustomParser.class.getName());
      assertFalse(_customParserInitialized);
      assertSame(constructor.newInstance("column", analyzer).getClass(), CustomParser.class);
      assertTrue(_customParserInitialized);
    }
  }

  /// Analyzer fixture that records initialization and accepts a configured constructor argument.
  public static class CustomAnalyzer extends Analyzer {
    static {
      _customAnalyzerInitialized = true;
    }

    private final int _value;

    public CustomAnalyzer(int value) {
      _value = value;
    }

    @Override
    protected TokenStreamComponents createComponents(String fieldName) {
      return new TokenStreamComponents(new KeywordTokenizer());
    }
  }

  /// Parser fixture that records initialization.
  public static class CustomParser extends QueryParser {
    static {
      _customParserInitialized = true;
    }

    public CustomParser(String fieldName, Analyzer analyzer) {
      super(fieldName, analyzer);
    }
  }

  @Test
  public void testRoundTripProperties()
      throws Exception {
    TextIndexConfig config =
        new TextIndexConfigBuilder().withLuceneAnalyzerClass("org.apache.lucene.analysis.core.KeywordAnalyzer")
            .withLuceneAnalyzerClassArgs(
                Arrays.asList(" \\,.\n\t()[]{}\"':=-_$\\?@&|#+/", "\\,.()[]{}\"':=-_$\\?@&|#+"))
            .withLuceneAnalyzerClassArgTypes(Arrays.asList("java.lang.String", "java.lang.String"))
            .withLuceneQueryParserClass("org.apache.pinot.utils.lucene.queryparser.FakeQueryParser")
            .withBuildOnDictionary(true).build();

    TextIndexUtils.writeConfigToPropertiesFile(TEMP_DIR, config);
    TextIndexConfig readConfig = TextIndexUtils.getUpdatedConfigFromPropertiesFile(
        new File(TEMP_DIR, V1Constants.Indexes.LUCENE_TEXT_INDEX_PROPERTIES_FILE),
        JsonUtils.stringToObject("{}", TextIndexConfig.class));
    assertEquals(readConfig, config);
  }

  /// A directory that cannot be listed, including one that does not exist or is not there at all, holds no index.
  @Test
  public void testUnlistableDirectoryHasNoColumnsWithIndex() {
    List<String> columns = List.of("colA", "colB");
    File missingDir = new File(TEMP_DIR, "doesNotExist");

    assertEquals(TextIndexUtils.getColumnsWithTextIndex(missingDir, columns), Set.of());
    assertEquals(TextIndexUtils.getColumnsWithLegacyNativeTextIndex(missingDir, columns), Set.of());
    assertEquals(TextIndexUtils.getColumnsWithTextIndex(null, columns), Set.of());
    assertEquals(TextIndexUtils.getColumnsWithLegacyNativeTextIndex(null, columns), Set.of());
  }
}
