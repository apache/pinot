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

import java.io.File;
import java.io.IOException;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.pinot.segment.local.segment.creator.impl.text.LuceneTextIndexCombined;
import org.apache.pinot.segment.local.segment.creator.impl.text.LuceneTextIndexCreator;
import org.apache.pinot.segment.local.segment.index.text.TextIndexConfigBuilder;
import org.apache.pinot.segment.local.segment.store.TextIndexUtils;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.segment.spi.index.TextIndexConfig.DocIdTranslatorMode;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;


public class LuceneTextIndexCompatibleTest {
  private static final String COLUMN = "Text";
  private static final int[] PINOT_IDS = {2, 0, 3, 1};

  @DataProvider
  public Object[][] legacyIndexLayouts() {
    return new Object[][]{{false}, {true}};
  }

  @Test(dataProvider = "legacyIndexLayouts")
  public void testLucene80IndexReader(boolean packed)
      throws IOException {
    File fixturePath =
        new File(LuceneTextIndexCompatibleTest.class.getClassLoader().getResource("data/lucene_80_index").getPath());
    File indexPath = Files.createTempDirectory("lucene80-compatibility").toFile();
    try {
      FileUtils.copyDirectory(fixturePath, indexPath);
      if (packed) {
        File luceneDir = new File(indexPath, COLUMN + V1Constants.Indexes.LUCENE_TEXT_INDEX_FILE_EXTENSION);
        File combinedFile = new File(indexPath, COLUMN + V1Constants.Indexes.LUCENE_COMBINE_TEXT_INDEX_FILE_EXTENSION);
        LuceneTextIndexCombined.combineLuceneIndexFiles(luceneDir, combinedFile.getAbsolutePath());
        TextIndexConfig config = new TextIndexConfigBuilder().setStoreInSegmentFile(true).build();
        try (PinotDataBuffer buffer = PinotDataBuffer.mapFile(combinedFile, true, 0, combinedFile.length(),
            ByteOrder.LITTLE_ENDIAN, "Lucene 8 packed text index");
            LuceneTextIndexReader reader = new LuceneTextIndexReader(COLUMN, buffer, 1000, config)) {
          assertEquals(reader.getDocIds("1", null, 1000).getCardinality(), 35);
        }
      } else {
        try (LuceneTextIndexReader reader = new LuceneTextIndexReader(COLUMN, indexPath, 1000, Map.of())) {
          assertEquals(reader.getDocIds("1", null, 1000).getCardinality(), 35);
        }
      }
    } finally {
      FileUtils.deleteDirectory(indexPath);
    }
  }

  @Test
  public void testDocValuesMappingDoesNotReadStoredDocuments()
      throws IOException {
    File segmentDir = Files.createTempDirectory("lucene-doc-values-mapping").toFile();
    try {
      File indexDir = writeMappedIndex(segmentDir, "all", false, false);
      try (Directory directory = FSDirectory.open(indexDir.toPath());
          DirectoryReader reader = spy(DirectoryReader.open(directory));
          PinotDataBuffer buffer = PinotDataBuffer.allocateDirect(PINOT_IDS.length * Integer.BYTES,
              ByteOrder.LITTLE_ENDIAN, "doc-id mapping test")) {
        assertTrue(reader.leaves().size() > 1);
        assertFalse(TextIndexUtils.fillDocIdMapping(reader, buffer, PINOT_IDS.length, null));
        for (int i = 0; i < PINOT_IDS.length; i++) {
          assertEquals(buffer.getInt(i * Integer.BYTES), PINOT_IDS[i]);
        }
        // Remapping the permuted mutable IDs back to Lucene order creates an identity mapping.
        assertTrue(TextIndexUtils.fillDocIdMapping(reader, buffer, PINOT_IDS.length, new int[]{1, 3, 0, 2}));
        for (int i = 0; i < PINOT_IDS.length; i++) {
          assertEquals(buffer.getInt(i * Integer.BYTES), i);
        }
        verify(reader, never()).storedFields();
      }
    } finally {
      FileUtils.deleteDirectory(segmentDir);
    }
  }

  @DataProvider(name = "mappingFormats")
  public Object[][] mappingFormats() {
    return new Object[][]{
        {"none", false, DocIdTranslatorMode.Default, false},
        {"mixed", false, DocIdTranslatorMode.Default, false},
        {"all", false, DocIdTranslatorMode.Default, false},
        {"none", true, DocIdTranslatorMode.TryOptimize, false},
        {"mixed", true, DocIdTranslatorMode.TryOptimize, false},
        {"all", true, DocIdTranslatorMode.TryOptimize, false},
        {"all", false, DocIdTranslatorMode.TryOptimize, true}
    };
  }

  @Test(dataProvider = "mappingFormats")
  public void testLegacyAndMixedDocValuesMapping(String docValuesMode, boolean deleteDocument,
      DocIdTranslatorMode translatorMode, boolean sortIndex)
      throws IOException {
    File segmentDir = Files.createTempDirectory("lucene-mixed-doc-values").toFile();
    try {
      writeMappedIndex(segmentDir, docValuesMode, deleteDocument, sortIndex);
      TextIndexConfig config =
          new TextIndexConfigBuilder().withDocIdTranslatorMode(translatorMode.name()).build();
      // Document ids are permuted and span multiple leaves. A deletion must not shift the remaining mappings.
      try (LuceneTextIndexReader reader = new LuceneTextIndexReader(COLUMN, segmentDir, PINOT_IDS.length, config)) {
        assertEquals(reader.getDocIds("tokenzero", null, PINOT_IDS.length).toArray(), new int[]{2});
        assertEquals(reader.getDocIds("tokentwo", null, PINOT_IDS.length).toArray(), new int[]{3});
        assertEquals(reader.getDocIds("tokenthree", null, PINOT_IDS.length).toArray(), new int[]{1});
        assertEquals(reader.getDocIds("matchall", null, PINOT_IDS.length).toArray(),
            deleteDocument ? new int[]{1, 2, 3} : new int[]{0, 1, 2, 3});
      }
      // A reload uses the persisted mapping generated from whichever representation each leaf provided.
      try (LuceneTextIndexReader reader = new LuceneTextIndexReader(COLUMN, segmentDir, PINOT_IDS.length, config)) {
        assertEquals(reader.getDocIds("matchall", null, PINOT_IDS.length).toArray(),
            deleteDocument ? new int[]{1, 2, 3} : new int[]{0, 1, 2, 3});
      }
    } finally {
      FileUtils.deleteDirectory(segmentDir);
    }
  }

  @Test
  public void testLegacyCombinedIndexWithoutMappingBuffer()
      throws IOException {
    File segmentDir = Files.createTempDirectory("lucene-legacy-combined").toFile();
    try {
      File indexDir = writeMappedIndex(segmentDir, "none", false, false);
      File combinedFile = new File(segmentDir, COLUMN + V1Constants.Indexes.LUCENE_COMBINE_TEXT_INDEX_FILE_EXTENSION);
      LuceneTextIndexCombined.combineLuceneIndexFiles(indexDir, combinedFile.toString());
      FileUtils.deleteDirectory(indexDir);
      TextIndexConfig config = new TextIndexConfigBuilder().setStoreInSegmentFile(true)
          .withDocIdTranslatorMode(DocIdTranslatorMode.Default.name()).build();
      try (PinotDataBuffer buffer = PinotDataBuffer.mapFile(combinedFile, true, 0, combinedFile.length(),
          ByteOrder.LITTLE_ENDIAN, "legacy combined text index test")) {
        assertNull(LuceneTextIndexBufferReader.extractDocIdMappingBuffer(buffer, COLUMN));
        try (LuceneTextIndexReader reader = new LuceneTextIndexReader(COLUMN, buffer, PINOT_IDS.length, config)) {
          assertEquals(reader.getDocIds("tokenzero", null, PINOT_IDS.length).toArray(), new int[]{2});
          assertEquals(reader.getDocIds("tokentwo", null, PINOT_IDS.length).toArray(), new int[]{3});
          assertEquals(reader.getDocIds("matchall", null, PINOT_IDS.length).toArray(), new int[]{0, 1, 2, 3});
        }
      }
    } finally {
      FileUtils.deleteDirectory(segmentDir);
    }
  }

  private static File writeMappedIndex(File segmentDir, String docValuesMode, boolean deleteDocument, boolean sortIndex)
      throws IOException {
    File indexDir = new File(segmentDir, COLUMN + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
    String[] tokens = {"tokenzero", "tokenone", "tokentwo", "tokenthree"};
    IndexWriterConfig writerConfig = new IndexWriterConfig(new StandardAnalyzer());
    if (sortIndex) {
      writerConfig.setIndexSort(new Sort(new SortField("order", SortField.Type.INT, true)));
    } else {
      writerConfig.setMergePolicy(NoMergePolicy.INSTANCE);
    }
    try (Directory directory = FSDirectory.open(indexDir.toPath());
        IndexWriter writer = new IndexWriter(directory, writerConfig)) {
      for (int i = 0; i < PINOT_IDS.length; i++) {
        Document document = new Document();
        document.add(new TextField(COLUMN, "matchall " + tokens[i], Field.Store.NO));
        document.add(new StringField("key", tokens[i], Field.Store.NO));
        document.add(new StoredField(LuceneTextIndexCreator.PINOT_DOC_ID_STORED_FIELD_NAME, PINOT_IDS[i]));
        if (docValuesMode.equals("all") || docValuesMode.equals("mixed") && i == 1) {
          document.add(
              new NumericDocValuesField(LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME, PINOT_IDS[i]));
        }
        if (sortIndex) {
          document.add(new NumericDocValuesField("order", i));
        }
        writer.addDocument(document);
        if (i % 2 == 1) {
          writer.commit();
        }
      }
      if (deleteDocument) {
        writer.deleteDocuments(new Term("key", tokens[1]));
        writer.commit();
      }
      if (sortIndex) {
        writer.forceMerge(1);
      }
    }
    return indexDir;
  }
}
