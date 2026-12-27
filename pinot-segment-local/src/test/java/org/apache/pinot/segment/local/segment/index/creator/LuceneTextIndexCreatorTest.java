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
package org.apache.pinot.segment.local.segment.index.creator;

import java.io.File;
import java.io.IOException;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.MultiDocValues;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.Lock;
import org.apache.pinot.segment.local.segment.creator.impl.text.LuceneTextIndexCombined;
import org.apache.pinot.segment.local.segment.creator.impl.text.LuceneTextIndexCreator;
import org.apache.pinot.segment.local.segment.index.readers.text.LuceneTextIndexBufferReader;
import org.apache.pinot.segment.local.segment.index.readers.text.LuceneTextIndexReader;
import org.apache.pinot.segment.local.segment.index.text.TextIndexConfigBuilder;
import org.apache.pinot.segment.local.segment.store.TextIndexUtils;
import org.apache.pinot.segment.local.utils.LuceneIndexTestUtils.FailingAnalyzer;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.ColumnStatistics;
import org.apache.pinot.segment.spi.creator.IndexCreationContext;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.segment.spi.index.TextIndexConfig.DocIdTranslatorMode;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class LuceneTextIndexCreatorTest {
  private static final File INDEX_DIR =
      new File(FileUtils.getTempDirectory(), LuceneTextIndexCreatorTest.class.toString());

  @BeforeMethod
  public void setUp()
      throws IOException {
    FileUtils.forceMkdir(INDEX_DIR);

    TextIndexConfig config = new TextIndexConfigBuilder().build();
    try (LuceneTextIndexCreator creator = new LuceneTextIndexCreator("foo", INDEX_DIR, true, false, null, null,
        config)) {
      creator.add("{\"clean\":\"this\"}");
      creator.add("{\"retain\":\"this\"}");
      creator.add("{\"keep\":\"this\"}");
      creator.add("{\"hold\":\"this\"}");
      creator.add("{\"clean\":\"that\"}");
      creator.seal();
    }
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    FileUtils.deleteDirectory(INDEX_DIR);
  }

  @Test
  public void testIndexWriterReaderMatchClean()
      throws IOException {
    // Use TextIndex reader to validate that reads work
    try (LuceneTextIndexReader reader = new LuceneTextIndexReader("foo", INDEX_DIR, 5, new HashMap<>())) {
      int[] matchedDocIds = reader.getDocIds("clean", 5).toArray();
      assertEquals(matchedDocIds.length, 2);
      assertEquals(matchedDocIds[0], 0);
      assertEquals(matchedDocIds[1], 4);
    }
  }

  @Test
  public void testIndexWriterReaderMatchHold()
      throws IOException {
    // Use TextIndex reader to validate that reads work
    try (LuceneTextIndexReader reader = new LuceneTextIndexReader("foo", INDEX_DIR, 5, new HashMap<>())) {
      int[] matchedDocIds = reader.getDocIds("hold", 5).toArray();
      assertEquals(matchedDocIds.length, 1);
      assertEquals(matchedDocIds[0], 3);
    }
  }

  @Test
  public void testIndexWriterReaderMatchRetain()
      throws IOException {
    // Use TextIndex reader to validate that reads work
    try (LuceneTextIndexReader reader = new LuceneTextIndexReader("foo", INDEX_DIR, 5, new HashMap<>())) {
      int[] matchedDocIds = reader.getDocIds("retain", 5).toArray();
      assertEquals(matchedDocIds.length, 1);
      assertEquals(matchedDocIds[0], 1);
    }
  }

  @Test
  public void testIndexWriterReaderMatchWithOrClause()
      throws IOException {
    // Use TextIndex reader to validate that reads work
    try (LuceneTextIndexReader reader = new LuceneTextIndexReader("foo", INDEX_DIR, 5, new HashMap<>())) {
      int[] matchedDocIds = reader.getDocIds("retain|keep", 5).toArray();
      assertEquals(matchedDocIds.length, 2);
      assertEquals(matchedDocIds[0], 1);
      assertEquals(matchedDocIds[1], 2);
    }
  }

  @Test
  public void testDocValuesReplaceStoredIdsForSingleAndMultiValueDocuments()
      throws IOException {
    String column = "values";
    TextIndexConfig config = new TextIndexConfigBuilder().build();
    try (LuceneTextIndexCreator creator =
        new LuceneTextIndexCreator(column, INDEX_DIR, true, false, null, null, config)) {
      creator.add("");
      creator.add(new String[]{"alpha", "beta"}, 2);
      creator.add(new String[0], 0);
      creator.add("gamma");
      creator.seal();
    }

    File indexDir = new File(INDEX_DIR, column + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
    try (Directory directory = FSDirectory.open(indexDir.toPath());
        DirectoryReader reader = DirectoryReader.open(directory)) {
      NumericDocValues ids =
          MultiDocValues.getNumericValues(reader, LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME);
      assertNull(MultiDocValues.getNumericValues(reader, LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME));
      assertEquals(reader.maxDoc(), 4);
      for (int i = 0; i < reader.maxDoc(); i++) {
        assertTrue(ids.advanceExact(i));
        assertEquals(ids.longValue(), i);
        assertNull(reader.storedFields().document(i).get(LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME));
      }
    }
    try (LuceneTextIndexReader reader = new LuceneTextIndexReader(column, INDEX_DIR, 4, config)) {
      assertEquals(reader.getDocIds("alpha", null, 4).toArray(), new int[]{1});
      assertEquals(reader.getDocIds("gamma", null, 4).toArray(), new int[]{3});
      assertEquals(reader.getDocIds("*:* ", null, 4).toArray(), new int[]{0, 1, 2, 3});
    }
  }

  @DataProvider
  public Object[][] persistedMappingModes() {
    return new Object[][]{
        {false, true, null}, {true, true, DocIdTranslatorMode.Default},
        {false, false, DocIdTranslatorMode.Default}, {true, false, DocIdTranslatorMode.TryOptimize},
        {false, true, DocIdTranslatorMode.Skip}, {true, true, DocIdTranslatorMode.Skip}
    };
  }

  @Test(dataProvider = "persistedMappingModes")
  public void testPersistedIndexMapping(boolean combined, boolean identity, DocIdTranslatorMode translatorMode)
      throws Exception {
    String column = "mapping";
    TextIndexConfig config = new TextIndexConfigBuilder().setStoreInSegmentFile(combined)
        .withDocIdTranslatorMode(translatorMode == null ? null : translatorMode.name()).build();
    int[] pinotDocIds = identity ? new int[]{0, 1, 2} : new int[]{2, 0, 1};
    try (LuceneTextIndexCreator creator =
        new LuceneTextIndexCreator(column, INDEX_DIR, true, false, null, false, null, combined, config)) {
      creator.add("alpha");
      creator.add("beta");
      creator.add("gamma");
      if (!identity) {
        String[] terms = {"alpha", "beta", "gamma"};
        for (int i = 0; i < terms.length; i++) {
          creator.getIndexWriter().updateNumericDocValue(new Term(column, terms[i]),
              LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME, pinotDocIds[i]);
        }
      }
      creator.seal();
      try (DirectoryReader reader = DirectoryReader.open(creator.getIndexWriter())) {
        NumericDocValues ids =
            MultiDocValues.getNumericValues(reader, LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME);
        if (translatorMode == DocIdTranslatorMode.Skip) {
          assertNull(ids);
        } else {
          assertNotNull(ids);
        }
        for (int i = 0; i < pinotDocIds.length; i++) {
          assertNull(reader.storedFields().document(i).get(LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME));
          if (ids != null) {
            assertTrue(ids.advanceExact(i));
            assertEquals(ids.longValue(), pinotDocIds[i]);
          }
        }
      }
    }

    File indexDir = new File(INDEX_DIR, column + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
    File combinedFile = new File(INDEX_DIR, column + V1Constants.Indexes.LUCENE_COMBINE_TEXT_INDEX_FILE_EXTENSION);
    String mappingFileName = column + V1Constants.Indexes.LUCENE_TEXT_INDEX_DOCID_MAPPING_FILE_EXTENSION;
    try (PinotDataBuffer buffer = combined
        ? PinotDataBuffer.mapFile(combinedFile, true, 0, combinedFile.length(), ByteOrder.LITTLE_ENDIAN,
            "combined text index test")
        : null) {
      assertEquals(combined
          ? LuceneTextIndexBufferReader.hasFile(buffer, mappingFileName)
          : new File(INDEX_DIR, mappingFileName).exists(), !identity);
      DocIdTranslatorMode persistedMode = identity ? DocIdTranslatorMode.Skip : DocIdTranslatorMode.Default;
      if (combined) {
        assertEquals(LuceneTextIndexBufferReader.extractProperties(buffer, column)
            .getProperty(FieldConfig.TEXT_INDEX_LUCENE_DOC_ID_TRANSLATOR_MODE), persistedMode.name());
      } else {
        assertEquals(TextIndexUtils.getUpdatedConfigFromPropertiesFile(
            new File(indexDir, V1Constants.Indexes.LUCENE_TEXT_INDEX_PROPERTIES_FILE), config).getDocIdTranslatorMode(),
            persistedMode);
      }
      try (LuceneTextIndexReader reader = combined
          ? new LuceneTextIndexReader(column, buffer, 3, config)
          : new LuceneTextIndexReader(column, INDEX_DIR, 3, config)) {
        assertEquals(reader.getDocIds("alpha", null, 3).toArray(), new int[]{pinotDocIds[0]});
        assertEquals(reader.getDocIds("gamma", null, 3).toArray(), new int[]{pinotDocIds[2]});
        assertEquals(reader.getDocIds("*:*", null, 3).toArray(), new int[]{0, 1, 2});
      }
    }
  }

  @DataProvider
  public Object[][] dictionaryMappingModes() {
    return new Object[][]{
        {false, null, 5}, {true, null, 5},
        {false, DocIdTranslatorMode.Skip, 1}, {true, DocIdTranslatorMode.Skip, 1}
    };
  }

  @Test
  public void testDictionaryTextIndexRejectsMismatchedCardinality() {
    ColumnStatistics statistics = mock(ColumnStatistics.class);
    when(statistics.getUniqueValuesSet()).thenReturn(new String[]{"alpha", "beta"});
    IndexCreationContext context = mock(IndexCreationContext.class);
    when(context.getFieldSpec()).thenReturn(new DimensionFieldSpec("dictionary", DataType.STRING, true));
    when(context.hasDictionary()).thenReturn(true);
    when(context.getColumnStatistics()).thenReturn(statistics);
    when(context.getCardinality()).thenReturn(3);
    TextIndexConfig config = new TextIndexConfigBuilder().withBuildOnDictionary(true).build();
    IllegalStateException exception = expectThrows(IllegalStateException.class,
        () -> StandardIndexes.text().createIndexCreator(context, config));
    assertEquals(exception.getMessage(),
        "Dictionary cardinality mismatch for TEXT index on column: dictionary: expected 3 values, got 2");
  }

  @Test
  public void testDictionaryTextIndexRollsBackFailedPopulation()
      throws IOException {
    String column = "dictionary";
    ColumnStatistics statistics = mock(ColumnStatistics.class);
    when(statistics.getUniqueValuesSet()).thenReturn(new String[]{"alpha", null});
    IndexCreationContext context = mock(IndexCreationContext.class);
    when(context.getFieldSpec()).thenReturn(new DimensionFieldSpec(column, DataType.STRING, true));
    when(context.hasDictionary()).thenReturn(true);
    when(context.getColumnStatistics()).thenReturn(statistics);
    when(context.getCardinality()).thenReturn(2);
    when(context.getIndexDir()).thenReturn(INDEX_DIR);
    when(context.isTextCommitOnClose()).thenReturn(true);
    TextIndexConfig config =
        new TextIndexConfigBuilder().setStoreInSegmentFile(true).withBuildOnDictionary(true).build();
    expectThrows(IllegalArgumentException.class, () -> StandardIndexes.text().createIndexCreator(context, config));
    assertFalse(new File(INDEX_DIR, column + V1Constants.Indexes.LUCENE_COMBINE_TEXT_INDEX_FILE_EXTENSION).exists());
    File indexDir = new File(INDEX_DIR, column + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
    try (Directory directory = FSDirectory.open(indexDir.toPath());
        Lock lock = directory.obtainLock(IndexWriter.WRITE_LOCK_NAME)) {
      lock.ensureValid();
      assertFalse(DirectoryReader.indexExists(directory));
    }
  }

  @Test(dataProvider = "dictionaryMappingModes")
  public void testDictionaryMappingAfterMerge(boolean combined, DocIdTranslatorMode translatorMode, int numRows)
      throws Exception {
    String column = "dictionary";
    TextIndexConfig config = new TextIndexConfigBuilder().setStoreInSegmentFile(combined).withBuildOnDictionary(true)
        .withDocIdTranslatorMode(translatorMode == null ? null : translatorMode.name()).build();
    try (LuceneTextIndexCreator creator =
        new LuceneTextIndexCreator(column, INDEX_DIR, true, false, null, false, null, combined, config)) {
      // Force an allowed Lucene merge order rather than depending on size heuristics or asynchronous merging.
      creator.getIndexWriter().getConfig().setMergePolicy(new TieredMergePolicy() {
        @Override
        public MergeSpecification findForcedMerges(SegmentInfos infos, int maxSegmentCount,
            Map<SegmentCommitInfo, Boolean> segmentsToMerge, MergeContext mergeContext) {
          if (infos.size() < 2) {
            return null;
          }
          MergeSpecification specification = new MergeSpecification();
          specification.add(new OneMerge(List.of(infos.info(2), infos.info(0), infos.info(1))));
          return specification;
        }
      });
      for (String value : List.of("alpha", "beta", "gamma")) {
        creator.add(value);
        creator.getIndexWriter().flush();
      }
      try (DirectoryReader reader = DirectoryReader.open(creator.getIndexWriter())) {
        assertEquals(reader.leaves().size(), 3);
      }
      creator.seal();
      try (DirectoryReader reader = DirectoryReader.open(creator.getIndexWriter())) {
        assertEquals(reader.leaves().size(), 1);
        NumericDocValues ids =
            MultiDocValues.getNumericValues(reader, LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME);
        for (int i = 0; i < 3; i++) {
          assertTrue(ids.advanceExact(i));
          assertEquals(ids.longValue(), new int[]{2, 0, 1}[i]);
        }
      }
    }

    File combinedFile = new File(INDEX_DIR, column + V1Constants.Indexes.LUCENE_COMBINE_TEXT_INDEX_FILE_EXTENSION);
    try (PinotDataBuffer buffer = combined
        ? PinotDataBuffer.mapFile(combinedFile, true, 0, combinedFile.length(), ByteOrder.LITTLE_ENDIAN,
            "dictionary text index test")
        : null;
        LuceneTextIndexReader reader = combined
            ? new LuceneTextIndexReader(column, buffer, numRows, config)
            : new LuceneTextIndexReader(column, INDEX_DIR, numRows, config)) {
      assertTrue(reader.isBuildOnDictionary());
      assertEquals(reader.getDictIds("alpha").toArray(), new int[]{0});
      assertEquals(reader.getDictIds("gamma").toArray(), new int[]{2});
      assertEquals(reader.getDictIds("*:* ").toArray(), new int[]{0, 1, 2});
      expectThrows(UnsupportedOperationException.class, () -> reader.getDocIds("alpha", null, numRows));
      expectThrows(UnsupportedOperationException.class, () -> reader.getNumMatchingDocs("alpha", null, numRows));
      expectThrows(UnsupportedOperationException.class, () -> reader.getDocScores("alpha", null, numRows));
      expectThrows(UnsupportedOperationException.class, () -> reader.getTextScoreStats("alpha", null));
    }
  }

  @Test
  public void testMissingPropertiesDefaultToPerRowIndex()
      throws Exception {
    File indexDir = new File(INDEX_DIR, "foo" + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
    Files.delete(new File(indexDir, V1Constants.Indexes.LUCENE_TEXT_INDEX_PROPERTIES_FILE).toPath());
    TextIndexConfig config = new TextIndexConfigBuilder().withBuildOnDictionary(true).build();
    try (LuceneTextIndexReader reader = new LuceneTextIndexReader("foo", INDEX_DIR, 5, config)) {
      assertFalse(reader.isBuildOnDictionary());
      assertEquals(reader.getDocIds("clean", null, 5).toArray(), new int[]{0, 4});
    }

    File combinedFile = new File(INDEX_DIR, "legacy.text");
    LuceneTextIndexCombined.combineLuceneIndexFiles(indexDir, combinedFile.getAbsolutePath(), INDEX_DIR, "foo");
    try (PinotDataBuffer buffer = PinotDataBuffer.mapFile(combinedFile, true, 0, combinedFile.length(),
        ByteOrder.LITTLE_ENDIAN, "legacy text index test");
        LuceneTextIndexReader reader = new LuceneTextIndexReader("foo", buffer, 5, config)) {
      assertFalse(reader.isBuildOnDictionary());
      assertEquals(reader.getDocIds("clean", null, 5).toArray(), new int[]{0, 4});
    }
  }

  @Test
  public void testDocValuesFieldNameColumnWithEmptyValues()
      throws IOException {
    String column = LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME;
    TextIndexConfig config = new TextIndexConfigBuilder().build();
    try (LuceneTextIndexCreator creator =
        new LuceneTextIndexCreator(column, INDEX_DIR, true, false, null, null, config)) {
      creator.add(new String[0], 0);
      creator.add(new String[]{"alpha"}, 1);
      creator.seal();
      try (DirectoryReader reader = DirectoryReader.open(creator.getIndexWriter())) {
        NumericDocValues ids =
            MultiDocValues.getNumericValues(reader, LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME);
        for (int i = 0; i < 2; i++) {
          assertTrue(ids.advanceExact(i));
          assertEquals(ids.longValue(), i);
          assertNull(reader.storedFields().document(i).get(LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME));
        }
      }
    }
    try (LuceneTextIndexReader reader = new LuceneTextIndexReader(column, INDEX_DIR, 2, config)) {
      assertEquals(reader.getDocIds("alpha", null, 2).toArray(), new int[]{1});
      assertEquals(reader.getDocIds("*:* ", null, 2).toArray(), new int[]{0, 1});
    }
  }

  @Test
  public void testAddValueAnalyzerFailsOn()
      throws IOException {
    String column = "values";
    TextIndexConfig config = new TextIndexConfigBuilder()
        .withLuceneAnalyzerClass(FailingAnalyzer.class.getName())
        .build();
    try (LuceneTextIndexCreator creator =
        new LuceneTextIndexCreator(column, INDEX_DIR, true, false, null, null, config)) {
      creator.add("alpha");
      creator.add("bad|x");
      creator.add(new String[]{"beta", "bad|x"}, 2);
      creator.add("gamma");
      creator.seal();
    }
    try (LuceneTextIndexReader reader = new LuceneTextIndexReader(column, INDEX_DIR, 4, config)) {
      assertEquals(reader.getDocIds("alpha", null, 4).toArray(), new int[]{0});
      assertEquals(reader.getDocIds("beta", null, 4).toArray(), new int[0]);
      assertEquals(reader.getDocIds("gamma", null, 4).toArray(), new int[]{3});
      assertEquals(reader.getDocIds("*:*", null, 4).toArray(), new int[]{0, 1, 2, 3});
    }
  }

  @Test
  public void testAddRethrowsTransientAnalyzerFailure()
      throws IOException {
    TextIndexConfig config = new TextIndexConfigBuilder()
        .withLuceneAnalyzerClass(FailingAnalyzer.class.getName())
        .build();
    try (LuceneTextIndexCreator creator =
        new LuceneTextIndexCreator("values", INDEX_DIR, true, false, null, null, config)) {
      creator.add("alpha");
      RuntimeException e = expectThrows(RuntimeException.class, () -> creator.add("unreadable"));
      assertTrue(ExceptionUtils.indexOfType(e, IOException.class) >= 0);
      e = expectThrows(RuntimeException.class, () -> creator.add(new String[]{"beta", "unclosable"}, 2));
      assertTrue(ExceptionUtils.indexOfType(e, IOException.class) >= 0);
      try (DirectoryReader reader = DirectoryReader.open(creator.getIndexWriter())) {
        assertEquals(reader.numDocs(), 3);
      }
    }
  }

  @Test
  public void testMutableIndexRetainsStoredFieldFallback()
      throws IOException {
    String column = "mutableValues";
    TextIndexConfig config = new TextIndexConfigBuilder().build();
    try (LuceneTextIndexCreator creator =
        new LuceneTextIndexCreator(column, INDEX_DIR, false, false, null, null, config)) {
      creator.add("alpha");
      creator.add(new String[0], 0);
      creator.getIndexWriter().commit();
      try (DirectoryReader reader = DirectoryReader.open(creator.getIndexWriter())) {
        assertNull(MultiDocValues.getNumericValues(reader, LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME));
        assertEquals(reader.storedFields().document(0)
            .get(LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME), "0");
      }
      try (LuceneTextIndexReader reader = new LuceneTextIndexReader(column, INDEX_DIR, 2, config)) {
        assertEquals(reader.getDocIds("alpha", null, 2).toArray(), new int[]{0});
        assertEquals(reader.getDocIds("*:* ", null, 2).toArray(), new int[]{0, 1});
      }
    }
  }

  @DataProvider
  public Object[][] mutableMappingModes() {
    return new Object[][]{
        {null, new int[]{0, 1, 2}, null, true},
        {DocIdTranslatorMode.TryOptimize, new int[]{0, 1, 2}, null, false},
        {DocIdTranslatorMode.TryOptimize, new int[]{0, 1, 2}, new int[]{2, 0, 1}, true},
        // Only the final immutable IDs are sequential in this case.
        {DocIdTranslatorMode.TryOptimize, new int[]{2, 0, 1}, new int[]{1, 2, 0}, false}
    };
  }

  /// Regression test for stale destination files, including mappings made identity or nonidentity by conversion.
  @Test(dataProvider = "mutableMappingModes")
  public void testConvertMutableSegmentCleansStaleDestFiles(DocIdTranslatorMode translatorMode, int[] mutableDocIds,
      int[] mutableToImmutableDocIdMap, boolean mappingExpected)
      throws Exception {
    String column = "foo";
    String segmentName = "regSeg";
    int numMutableDocs = 3;
    int numStaleDocs = 10;

    File scratch = Files.createTempDirectory(
        "LuceneTextIndexCreatorTest_stale_dest_").toFile();
    try {
      // 1. Build the mutable Lucene index
      File consumerDir = new File(scratch, "consumerDir");
      File mutableIndexDir = new File(new File(consumerDir, segmentName),
          column + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
      FileUtils.forceMkdir(mutableIndexDir);
      try (Directory directory = FSDirectory.open(mutableIndexDir.toPath());
          IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(new StandardAnalyzer()))) {
        for (int mutableDocId : mutableDocIds) {
          writer.addDocument(buildDoc(mutableDocId));
        }
      }

      // 2. segmentIndexDir's parent
      File tmpSegmentParent = new File(scratch, "tmp-" + segmentName + "-1");
      File segmentIndexDir = new File(tmpSegmentParent, segmentName);
      FileUtils.forceMkdir(segmentIndexDir);

      // 3. Pre-populate the v1 destination with stale Lucene files that simulate a prior crashed
      //    or killed conversion
      File destIndexDir = new File(segmentIndexDir,
          column + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
      FileUtils.forceMkdir(destIndexDir);
      writeLuceneDocs(destIndexDir, /* startDocId */ 100, numStaleDocs, /* multiSegment */ true);

      File staleSentinel = new File(destIndexDir, "stale_from_prior_attempt.bin");
      FileUtils.writeByteArrayToFile(staleSentinel, new byte[]{0x01, 0x02, 0x03});

      // 4. commit=true && realtimeConversion=true && reuseMutableIndex=true triggers
      //    convertMutableSegment.
      TextIndexConfig config = new TextIndexConfigBuilder().withReuseMutableIndex(true)
          .withDocIdTranslatorMode(translatorMode == null ? null : translatorMode.name()).build();
      try (LuceneTextIndexCreator creator = new LuceneTextIndexCreator(column, segmentIndexDir,
          /* commit */ true, /* realtimeConversion */ true, consumerDir,
          /* mutableSegmentCompacted */ false, mutableToImmutableDocIdMap,
          /* combineAndCleanupFiles */ false, config)) {
        // Constructor performs the conversion; no add()/seal() on the reuse path.
      }

      // 5a. Dest wipe: sentinel must be gone.
      assertFalse(staleSentinel.exists(),
          "Stale file at v1 destination must be removed before conversion to "
              + "avoid CREATE_OR_APPEND picking up leftovers from a prior attempt");

      // 5b. Lucene's view of the destination must match the mutable input's doc count, not the
      //     stale leftover's. Pre-fix, Lucene opens stale's higher-N segments file and reports
      //     numStaleDocs instead.
      try (Directory destDir = FSDirectory.open(destIndexDir.toPath());
          DirectoryReader reader = DirectoryReader.open(destDir)) {
        assertEquals(reader.numDocs(), numMutableDocs,
            "Converted Lucene index must contain exactly the mutable input's document count, not "
                + "stale leftovers from a prior attempt");
      }

      // 5c. DocId mapping file is sized by Lucene's numDocs at write time and remapped by the
      //     segment's numDocs at read time - a mismatch here is what produced AIOOB in production.
      File mappingFile = new File(segmentIndexDir,
          column + V1Constants.Indexes.LUCENE_TEXT_INDEX_DOCID_MAPPING_FILE_EXTENSION);
      assertEquals(mappingFile.exists(), mappingExpected);
      if (mappingExpected) {
        assertEquals(mappingFile.length(), (long) Integer.BYTES * numMutableDocs,
            "DocId mapping file must be sized for the segment's numDocs only");
      }
      if (translatorMode == DocIdTranslatorMode.TryOptimize) {
        File propertiesFile = new File(destIndexDir, V1Constants.Indexes.LUCENE_TEXT_INDEX_PROPERTIES_FILE);
        assertEquals(TextIndexUtils.getUpdatedConfigFromPropertiesFile(propertiesFile, config).getDocIdTranslatorMode(),
            mappingExpected ? DocIdTranslatorMode.Default : DocIdTranslatorMode.Skip);
      }

      // 5d. End-to-end read
      try (LuceneTextIndexReader reader = new LuceneTextIndexReader(column, segmentIndexDir,
          numMutableDocs, config)) {
        assertEquals(reader.getDocIds("doc", null, numMutableDocs).toArray(), new int[]{0, 1, 2});
        assertEquals(reader.getDocIds("0", null, numMutableDocs).toArray(),
            new int[]{mutableToImmutableDocIdMap == null ? 0 : mutableToImmutableDocIdMap[0]});
      }
    } finally {
      FileUtils.deleteDirectory(scratch);
    }
  }

  @Test
  public void testConvertMutableSegmentRejectsMissingStoredDocId()
      throws IOException {
    String column = "foo";
    String segmentName = "missingDocId";
    File consumerDir = new File(INDEX_DIR, "consumerDir");
    File mutableIndexDir = new File(new File(consumerDir, segmentName),
        column + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
    FileUtils.forceMkdir(mutableIndexDir);
    try (Directory directory = FSDirectory.open(mutableIndexDir.toPath());
        IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(new StandardAnalyzer()))) {
      writer.addDocument(buildDoc(0));
      Document corruptDocument = buildDoc(1);
      corruptDocument.removeField(LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME);
      writer.addDocument(corruptDocument);
      writer.commit();
    }

    File segmentIndexDir = new File(new File(INDEX_DIR, "tmp-" + segmentName + "-1"), segmentName);
    FileUtils.forceMkdir(segmentIndexDir);
    TextIndexConfig config = new TextIndexConfigBuilder().withReuseMutableIndex(true).build();
    RuntimeException exception = expectThrows(RuntimeException.class, () -> {
      try (LuceneTextIndexCreator creator =
          new LuceneTextIndexCreator(column, segmentIndexDir, true, true, consumerDir, null, config)) {
        // Conversion must reject the legacy index before a reader can consume its mapping.
      }
    });
    Throwable rootCause = exception;
    while (rootCause.getCause() != null) {
      rootCause = rootCause.getCause();
    }
    assertTrue(rootCause instanceof IOException);
    assertEquals(rootCause.getMessage(), "Missing Pinot document id for Lucene document: 1");
  }

  private static void writeLuceneDocs(File indexDir, int startDocId, int count, boolean multiSegment)
      throws IOException {
    try (Directory directory = FSDirectory.open(indexDir.toPath());
        IndexWriter writer = new IndexWriter(directory,
            new IndexWriterConfig(new StandardAnalyzer())
                .setOpenMode(IndexWriterConfig.OpenMode.CREATE))) {
      int splitAt = multiSegment ? Math.max(1, count / 2) : count;
      for (int i = 0; i < splitAt; i++) {
        writer.addDocument(buildDoc(startDocId + i));
      }
      if (multiSegment) {
        writer.commit();
        for (int i = splitAt; i < count; i++) {
          writer.addDocument(buildDoc(startDocId + i));
        }
        writer.commit();
        writer.forceMerge(1, true);
      }
      writer.commit();
    }
  }

  private static Document buildDoc(int docId) {
    Document doc = new Document();
    doc.add(new TextField("foo", "doc " + docId, Field.Store.NO));
    doc.add(new StoredField(LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME, docId));
    return doc;
  }
}
