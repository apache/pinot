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
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.segment.local.segment.index.text.TextIndexConfigBuilder;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.spi.utils.JsonUtils;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.expectThrows;


public class TextIndexUtilsTest {
  private static final File TEMP_DIR = new File(FileUtils.getTempDirectory(), "TextIndexUtilsTest");
  private static boolean _unrelatedTypeInitialized;

  @Test
  public void testTextIndexClassValidationDoesNotInitializeUnrelatedTypes()
      throws Exception {
    String className = UnrelatedType.class.getName();
    assertEquals(TextIndexUtils.parseSupportedTypes(className), UnrelatedType.class);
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
