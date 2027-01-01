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

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.commons.io.FileUtils;
import org.apache.lucene.index.Term;
import org.apache.pinot.segment.local.PinotBuffersAfterMethodCheckRule;
import org.apache.pinot.segment.local.segment.creator.impl.text.LuceneTextIndexCreator;
import org.apache.pinot.segment.local.segment.index.readers.text.LuceneTextIndexReader;
import org.apache.pinot.segment.local.segment.index.text.TextIndexConfigBuilder;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.SegmentVersion;
import org.apache.pinot.segment.spi.index.StandardIndexes;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.segment.spi.store.ColumnIndexDirectory;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.util.TestUtils;
import org.mockito.Mockito;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


public class SingleFileIndexDirectoryTest implements PinotBuffersAfterMethodCheckRule {
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), SingleFileIndexDirectoryTest.class.toString());

  static final long ONE_KB = 1024L;
  static final long ONE_MB = ONE_KB * ONE_KB;
  static final long ONE_GB = ONE_MB * ONE_KB;

  private SegmentMetadataImpl _segmentMetadata;

  @BeforeMethod
  public void setUp()
      throws IOException {
    TestUtils.ensureDirectoriesExistAndEmpty(TEMP_DIR);
    writeMetadata();
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    FileUtils.deleteDirectory(TEMP_DIR);
  }

  void writeMetadata() {
    SegmentMetadataImpl meta = Mockito.mock(SegmentMetadataImpl.class);
    Mockito.when(meta.getVersion()).thenReturn(SegmentVersion.v3);
    Mockito.when(meta.getStarTreeV2MetadataList()).thenReturn(null);
    _segmentMetadata = meta;
  }

  @Test
  public void testWithEmptyDir()
      throws Exception {
    // segmentDir does not have anything to begin with
    assertEquals(TEMP_DIR.list().length, 0);
    final byte[] dataBytes;
    try (SingleFileIndexDirectory columnDirectory = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata,
        ReadMode.mmap);
        PinotDataBuffer writtenBuffer = columnDirectory.newBuffer("foo", StandardIndexes.dictionary(), 1024)) {
      String data = "This is a test string";
      dataBytes = data.getBytes();
      int pos = 0;
      for (byte b : dataBytes) {
        writtenBuffer.putByte(pos++, b);
      }
    }

    Mockito.when(_segmentMetadata.getAllColumns()).thenReturn(new TreeSet<>(Arrays.asList("foo")));
    try (SingleFileIndexDirectory directoryReader = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata,
        ReadMode.mmap);
        PinotDataBuffer readBuffer = directoryReader.getBuffer("foo", StandardIndexes.dictionary())) {
      assertEquals(1024, readBuffer.size());
      int length = dataBytes.length;
      for (int i = 0; i < length; i++) {
        byte b = readBuffer.getByte(i);
        assertEquals(dataBytes[i], b);
      }
    }
  }

  @Test
  public void testMmapLargeBuffer()
      throws Exception {
    testMultipleRW(ReadMode.mmap, 6, 4L * ONE_MB);
  }

  @Test
  public void testLargeRWDirectBuffer()
      throws Exception {
    testMultipleRW(ReadMode.heap, 6, 3L * ONE_MB);
  }

  @Test
  public void testModeChange()
      throws Exception {
    // first verify it all works for one mode
    long size = 2L * ONE_MB;
    testMultipleRW(ReadMode.heap, 6, size);
    try (ColumnIndexDirectory columnDirectory = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata,
        ReadMode.mmap)) {
      ColumnIndexDirectoryTestHelper.verifyMultipleReads(columnDirectory, "foo", 6);
    }
  }

  private void testMultipleRW(ReadMode readMode, int numIter, long size)
      throws Exception {
    try (
        SingleFileIndexDirectory columnDirectory = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, readMode)) {
      ColumnIndexDirectoryTestHelper.performMultipleWrites(columnDirectory, "foo", size, numIter);
    }

    // now read and validate data
    try (ColumnIndexDirectory columnDirectory = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, readMode)) {
      ColumnIndexDirectoryTestHelper.verifyMultipleReads(columnDirectory, "foo", numIter);
    }
  }

  @Test(expectedExceptions = RuntimeException.class)
  public void testWriteExisting()
      throws Exception {
    try (SingleFileIndexDirectory columnDirectory = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata,
        ReadMode.mmap)) {
      columnDirectory.newBuffer("column1", StandardIndexes.dictionary(), 1024);
    }
    try (SingleFileIndexDirectory columnDirectory = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata,
        ReadMode.mmap)) {
      columnDirectory.newBuffer("column1", StandardIndexes.dictionary(), 1024);
    }
  }

  @Test(expectedExceptions = RuntimeException.class)
  public void testMissingIndex()
      throws IOException, ConfigurationException {
    try (SingleFileIndexDirectory columnDirectory = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata,
        ReadMode.mmap)) {
      columnDirectory.getBuffer("column1", StandardIndexes.dictionary());
    }
  }

  @Test
  public void testRemoveIndex()
      throws IOException, ConfigurationException {
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      sfd.newBuffer("col1", StandardIndexes.dictionary(), 1024);
      sfd.removeIndex("col1", StandardIndexes.dictionary());
      assertFalse(sfd.hasIndexFor("col1", StandardIndexes.dictionary()));
    }
  }

  @Test
  public void testCleanupRemovedIndices()
      throws IOException, ConfigurationException {
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      PinotDataBuffer buf = sfd.newBuffer("col1", StandardIndexes.forward(), 1024);
      buf.putInt(0, 1); // from begin position.

      buf = sfd.newBuffer("col1", StandardIndexes.dictionary(), 1024);
      buf.putChar(111, 'h');

      buf = sfd.newBuffer("col2", StandardIndexes.forward(), 1024);
      buf.putChar(222, 'w');

      buf = sfd.newBuffer("col1", StandardIndexes.json(), 1024);
      buf.putLong(333, 111111L);

      buf = sfd.newBuffer("col2", StandardIndexes.h3(), 1024);
      buf.putDouble(1016, 222.222); // touch end position.
    }

    // Remove the JSON index to trigger cleanup, but keep H3 index.
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      assertTrue(sfd.hasIndexFor("col1", StandardIndexes.json()));
      sfd.removeIndex("col1", StandardIndexes.json());
    }

    // Read indices back and check the content.
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      assertFalse(sfd.hasIndexFor("col1", StandardIndexes.json()));

      assertTrue(sfd.hasIndexFor("col1", StandardIndexes.forward()));
      PinotDataBuffer buf = sfd.getBuffer("col1", StandardIndexes.forward());
      assertEquals(buf.getInt(0), 1);

      assertTrue(sfd.hasIndexFor("col1", StandardIndexes.dictionary()));
      buf = sfd.getBuffer("col1", StandardIndexes.dictionary());
      assertEquals(buf.getChar(111), 'h');

      assertTrue(sfd.hasIndexFor("col2", StandardIndexes.forward()));
      buf = sfd.getBuffer("col2", StandardIndexes.forward());
      assertEquals(buf.getChar(222), 'w');

      assertTrue(sfd.hasIndexFor("col2", StandardIndexes.h3()));
      buf = sfd.getBuffer("col2", StandardIndexes.h3());
      assertEquals(buf.getDouble(1016), 222.222);
    }
  }

  @Test
  public void testRemoveTextIndices()
      throws IOException, ConfigurationException {
    TextIndexConfig config = new TextIndexConfigBuilder().build();
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap);
        LuceneTextIndexCreator fooCreator = new LuceneTextIndexCreator("foo", TEMP_DIR, true, false, null, null,
            config);
        LuceneTextIndexCreator barCreator = new LuceneTextIndexCreator("bar", TEMP_DIR, true, false, null, null,
            config)) {
      PinotDataBuffer buf = sfd.newBuffer("col1", StandardIndexes.forward(), 1024);
      buf.putInt(0, 1);

      buf = sfd.newBuffer("col1", StandardIndexes.dictionary(), 1024);
      buf.putChar(111, 'h');

      fooCreator.add("{\"clean\":\"this\"}");
      fooCreator.add("{\"other\":\"that\"}");
      // Keep valid nonidentity mappings so removal covers both the index and its required sidecar.
      fooCreator.getIndexWriter().updateNumericDocValue(new Term("foo", "clean"),
          LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME, 1);
      fooCreator.getIndexWriter().updateNumericDocValue(new Term("foo", "other"),
          LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME, 0);
      fooCreator.seal();
      barCreator.add("{\"retain\":\"this\"}");
      barCreator.add("{\"keep\":\"this\"}");
      barCreator.add("{\"hold\":\"this\"}");
      barCreator.getIndexWriter().updateNumericDocValue(new Term("bar", "retain"),
          LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME, 2);
      barCreator.getIndexWriter().updateNumericDocValue(new Term("bar", "hold"),
          LuceneTextIndexCreator.PINOT_DOC_ID_DOC_VALUES_FIELD_NAME, 0);
      barCreator.seal();
    }

    // Remove the Text index to trigger cleanup.
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      assertTrue(sfd.hasIndexFor("foo", StandardIndexes.text()));
      // Verify that the persisted mappings translate the permuted IDs before cleanup.
      try (LuceneTextIndexReader fooReader = new LuceneTextIndexReader("foo", TEMP_DIR, 2, new HashMap<>())) {
        assertEquals(fooReader.getDocIds("clean", null, 2).toArray(), new int[]{1});
      }
      try (LuceneTextIndexReader barReader = new LuceneTextIndexReader("bar", TEMP_DIR, 3, new HashMap<>())) {
        assertEquals(barReader.getDocIds("retain", null, 3).toArray(), new int[]{2});
      }

      assertTrue(
          new File(TEMP_DIR, "foo" + V1Constants.Indexes.LUCENE_TEXT_INDEX_DOCID_MAPPING_FILE_EXTENSION).exists());
      // Both files for TextIndex should be removed.
      sfd.removeIndex("foo", StandardIndexes.text());
      assertFalse(new File(TEMP_DIR, "foo" + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION).exists());
      assertFalse(
          new File(TEMP_DIR, "foo" + V1Constants.Indexes.LUCENE_TEXT_INDEX_DOCID_MAPPING_FILE_EXTENSION).exists());
    }
    assertTrue(new File(TEMP_DIR, "bar" + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION).exists());
    assertTrue(
        new File(TEMP_DIR, "bar" + V1Constants.Indexes.LUCENE_TEXT_INDEX_DOCID_MAPPING_FILE_EXTENSION).exists());

    // Read indices back and check the content.
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      assertFalse(sfd.hasIndexFor("foo", StandardIndexes.text()));

      assertTrue(sfd.hasIndexFor("col1", StandardIndexes.forward()));
      PinotDataBuffer buf = sfd.getBuffer("col1", StandardIndexes.forward());
      assertEquals(buf.getInt(0), 1);

      assertTrue(sfd.hasIndexFor("col1", StandardIndexes.dictionary()));
      buf = sfd.getBuffer("col1", StandardIndexes.dictionary());
      assertEquals(buf.getChar(111), 'h');

      assertTrue(sfd.hasIndexFor("bar", StandardIndexes.text()));

      // Check if the text index still work.
      try (LuceneTextIndexReader barReader = new LuceneTextIndexReader("bar", TEMP_DIR, 3, new HashMap<>())) {
        assertEquals(barReader.getDocIds("retain", null, 3).toArray(), new int[]{2});
        MutableRoaringBitmap ids = barReader.getDocIds("retain hold", 3);
        assertTrue(ids.contains(0));
        assertTrue(ids.contains(2));
      }
    }
  }

  @Test
  public void testCopyIndices()
      throws IOException {
    File srcTmp = new File(TEMP_DIR, UUID.randomUUID().toString());
    if (!srcTmp.exists()) {
      FileUtils.touch(srcTmp);
    }
    File dstTmp = new File(TEMP_DIR, UUID.randomUUID().toString());
    TreeMap<IndexKey, IndexEntry> indicesToCopy = new TreeMap<>(Map.of(
        new IndexKey("foo", StandardIndexes.inverted()),
        new IndexEntry(new IndexKey("foo", StandardIndexes.inverted()), 0, 0),
        new IndexKey("foo", StandardIndexes.forward()),
        new IndexEntry(new IndexKey("foo", StandardIndexes.forward()), 0, 0),
        new IndexKey("bar", StandardIndexes.forward()),
        new IndexEntry(new IndexKey("bar", StandardIndexes.forward()), 0, 0),
        new IndexKey("bar", StandardIndexes.dictionary()),
        new IndexEntry(new IndexKey("bar", StandardIndexes.dictionary()), 0, 0),
        new IndexKey("bar", StandardIndexes.json()),
        new IndexEntry(new IndexKey("bar", StandardIndexes.json()), 0, 0)));
    List<IndexEntry> retained = SingleFileIndexDirectory.copyIndices(srcTmp, dstTmp, indicesToCopy);
    List<IndexKey> retainedKeys = retained.stream().map(e -> e._key).collect(Collectors.toList());
    // The returned entries are sorted.
    assertEquals(retainedKeys, Arrays
        .asList(new IndexKey("bar", StandardIndexes.dictionary()), new IndexKey("bar", StandardIndexes.forward()),
            new IndexKey("bar", StandardIndexes.json()), new IndexKey("foo", StandardIndexes.forward()),
            new IndexKey("foo", StandardIndexes.inverted())));
  }

  @Test
  public void testPersistIndexMaps()
      throws IOException {
    ByteArrayOutputStream output = new ByteArrayOutputStream(1024 * 1024);
    try (PrintWriter pw = new PrintWriter(output)) {
      List<IndexEntry> entries = Arrays
          .asList(new IndexEntry(new IndexKey("foo", StandardIndexes.inverted()), 0, 1024),
              new IndexEntry(new IndexKey("bar", StandardIndexes.inverted()), 1024, 100),
              new IndexEntry(new IndexKey("baz", StandardIndexes.inverted()), 1124, 200),
              new IndexEntry(new IndexKey("=special", StandardIndexes.inverted()), 1324, 200),
              new IndexEntry(new IndexKey("period.:colon", StandardIndexes.inverted()), 1524, 200));
      SingleFileIndexDirectory.persistIndexMaps(entries, pw);
    }
    assertEquals(output.toString(), "foo.inverted_index.startOffset = 0\nfoo.inverted_index.size = 1024\n"
        + "bar.inverted_index.startOffset = 1024\nbar.inverted_index.size = 100\n"
        + "baz.inverted_index.startOffset = 1124\nbaz.inverted_index.size = 200\n"
        + "\\=special.inverted_index.startOffset = 1324\n\\=special.inverted_index.size = 200\n"
        + "period.\\:colon.inverted_index.startOffset = 1524\nperiod.\\:colon.inverted_index.size = 200\n");
  }

  @Test
  public void testCloseAggregatesBufferFailures()
      throws Exception {
    SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap);
    PinotDataBuffer buf1 = Mockito.mock(PinotDataBuffer.class);
    PinotDataBuffer buf2 = Mockito.mock(PinotDataBuffer.class);
    Mockito.doThrow(new RuntimeException("flush failed")).when(buf1).close();
    Mockito.doThrow(new IOException("close failed")).when(buf2).close();

    Field allocBuffersField = SingleFileIndexDirectory.class.getDeclaredField("_allocBuffers");
    allocBuffersField.setAccessible(true);
    @SuppressWarnings("unchecked")
    List<PinotDataBuffer> allocBuffers = (List<PinotDataBuffer>) allocBuffersField.get(sfd);
    allocBuffers.add(buf1);
    allocBuffers.add(buf2);

    try {
      sfd.close();
      fail("Expected IOException");
    } catch (IOException e) {
      assertEquals(e.getCause().getMessage(), "flush failed");
      assertEquals(e.getCause().getSuppressed().length, 1);
      assertEquals(e.getCause().getSuppressed()[0].getMessage(), "close failed");
    }

    // Every close is attempted, so a failure in one buffer does not leak the remaining buffers.
    Mockito.verify(buf1).close();
    Mockito.verify(buf2).close();
  }

  /// A buffer that fails to flush on close leaves the index file unreliable, so the indices marked for removal are not
  /// cleaned up, which would rewrite the index file and index map. Not even by a second close, e.g. by the owner of the
  /// directory, which finds the buffer closed and no longer fails.
  @Test
  public void testCloseAfterFlushFailureDoesNotCleanupRemovedIndices()
      throws Exception {
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      sfd.newBuffer("col1", StandardIndexes.forward(), 1024).putInt(0, 1);
      sfd.newBuffer("col1", StandardIndexes.json(), 1024).putLong(333, 111111L);
    }
    File indexFile = new File(TEMP_DIR, V1Constants.INDEX_FILE_NAME);
    File indexMapFile = new File(TEMP_DIR, V1Constants.INDEX_MAP_FILE_NAME);
    byte[] indexFileBytes = FileUtils.readFileToByteArray(indexFile);
    byte[] indexMapFileBytes = FileUtils.readFileToByteArray(indexMapFile);

    SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap);
    sfd.removeIndex("col1", StandardIndexes.json());
    // A buffer whose first close fails to flush, and whose second close finds it closed.
    PinotDataBuffer buffer = Mockito.mock(PinotDataBuffer.class);
    Mockito.doThrow(new IOException("flush failed")).doNothing().when(buffer).close();
    Field allocBuffersField = SingleFileIndexDirectory.class.getDeclaredField("_allocBuffers");
    allocBuffersField.setAccessible(true);
    @SuppressWarnings("unchecked")
    List<PinotDataBuffer> allocBuffers = (List<PinotDataBuffer>) allocBuffersField.get(sfd);
    allocBuffers.add(buffer);

    IOException e = expectThrows(IOException.class, sfd::close);
    assertEquals(e.getMessage(), "flush failed");
    sfd.close();

    // The index file and index map are as they were, still holding the index marked for removal.
    assertEquals(FileUtils.readFileToByteArray(indexFile), indexFileBytes);
    assertEquals(FileUtils.readFileToByteArray(indexMapFile), indexMapFileBytes);
  }

  @Test
  public void testGetColumnIndices()
      throws Exception {
    TextIndexConfig config = new TextIndexConfigBuilder().build();
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap);
        LuceneTextIndexCreator fooCreator = new LuceneTextIndexCreator("foo", TEMP_DIR, true, false, null, null,
            config);
        LuceneTextIndexCreator barCreator = new LuceneTextIndexCreator("bar", TEMP_DIR, true, false, null, null,
            config)) {
      PinotDataBuffer buf = sfd.newBuffer("col1", StandardIndexes.forward(), 1024);
      buf.putInt(0, 111);
      buf = sfd.newBuffer("col2", StandardIndexes.dictionary(), 1024);
      buf.putInt(0, 222);
      buf = sfd.newBuffer("col3", StandardIndexes.forward(), 1024);
      buf.putInt(0, 333);
      buf = sfd.newBuffer("col4", StandardIndexes.inverted(), 1024);
      buf.putInt(0, 444);
      buf = sfd.newBuffer("col5", StandardIndexes.h3(), 1024);
      buf.putInt(0, 555);

      fooCreator.add("{\"clean\":\"this\"}");
      fooCreator.seal();
      barCreator.add("{\"retain\":\"this\"}");
      barCreator.add("{\"keep\":\"this\"}");
      barCreator.add("{\"hold\":\"this\"}");
      barCreator.seal();
    }

    // Need segmentMetadata to tell the full set of columns in this segment.
    when(_segmentMetadata.getAllColumns())
        .thenReturn(new TreeSet<>(Arrays.asList("col1", "col2", "col3", "col4", "foo", "bar")));
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.forward()),
          new HashSet<>(Arrays.asList("col1", "col3")));
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.dictionary()),
          new HashSet<>(List.of("col2")));
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.inverted()),
          new HashSet<>(List.of("col4")));
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.h3()), new HashSet<>(List.of("col5")));
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.text()), new HashSet<>(Arrays.asList("foo", "bar")));

      sfd.removeIndex("col1", StandardIndexes.forward());
      sfd.removeIndex("col2", StandardIndexes.dictionary());
      sfd.removeIndex("col5", StandardIndexes.h3());
      sfd.removeIndex("foo", StandardIndexes.text());
      sfd.removeIndex("col111", StandardIndexes.dictionary());

      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.forward()),
          new HashSet<>(List.of("col3")));
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.dictionary()), new HashSet<>(Set.of()));
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.inverted()),
          new HashSet<>(List.of("col4")));
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.h3()), new HashSet<>(Set.of()));
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.text()),
          new HashSet<>(List.of("bar")));
    }
  }

  /// Vector indexes may live either as a sibling file next to `columns.psf` or as a typed entry
  /// inside it, so `getColumnsWithIndex(vector())` has to union a filesystem view with
  /// `_columnEntries`. Discovery is purely name-based (`<column><extension>`), which is what this
  /// asserts — including the two ways a name-based scan can go wrong: crediting a sidecar to a column
  /// that is not in the segment, and mis-parsing a file whose name merely *contains* an extension.
  @Test
  public void testGetColumnsWithVectorIndex()
      throws Exception {
    // Sidecar forms, one per extension family, to cover more than a single spelling.
    createEmptyFile("hnswCol" + V1Constants.Indexes.VECTOR_HNSW_INDEX_FILE_EXTENSION);
    createEmptyFile("ivfCol" + V1Constants.Indexes.VECTOR_IVF_FLAT_INDEX_FILE_EXTENSION);
    // Lucene-backed vector indexes are directories, not files — both must be discovered.
    FileUtils.forceMkdir(new File(TEMP_DIR, "dirCol" + V1Constants.Indexes.VECTOR_V912_INDEX_FILE_EXTENSION));
    // A sidecar for a column the segment does not declare must not be reported.
    createEmptyFile("strayCol" + V1Constants.Indexes.VECTOR_HNSW_INDEX_FILE_EXTENSION);
    // A name that merely contains an extension is not "<column><extension>" for any real column, so
    // it must not be credited to anything. This is the case a suffix-stripping scan gets wrong.
    createEmptyFile("notAColumn" + V1Constants.Indexes.VECTOR_INDEX_FILE_EXTENSION + ".bak");

    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      // A consolidated vector index — tracked in _columnEntries rather than on disk.
      PinotDataBuffer buf = sfd.newBuffer("psfCol", StandardIndexes.vector(), 1024);
      buf.putInt(0, 777);
    }

    when(_segmentMetadata.getAllColumns()).thenReturn(
        new TreeSet<>(Arrays.asList("hnswCol", "ivfCol", "dirCol", "psfCol", "plainCol")));
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.vector()),
          new HashSet<>(Arrays.asList("hnswCol", "ivfCol", "dirCol", "psfCol")));
    }
  }

  /// A segment with no vector index anywhere reports none — the common case, and the one that used to
  /// cost `columns × extensions` existence probes to answer.
  @Test
  public void testGetColumnsWithVectorIndexWhenAbsent()
      throws Exception {
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      PinotDataBuffer buf = sfd.newBuffer("col1", StandardIndexes.forward(), 1024);
      buf.putInt(0, 111);
    }
    when(_segmentMetadata.getAllColumns()).thenReturn(new TreeSet<>(Arrays.asList("col1", "col2")));
    try (SingleFileIndexDirectory sfd = new SingleFileIndexDirectory(TEMP_DIR, _segmentMetadata, ReadMode.mmap)) {
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.vector()), Set.of());
      assertEquals(sfd.getColumnsWithIndex(StandardIndexes.text()), Set.of());
    }
  }

  private static void createEmptyFile(String name)
      throws IOException {
    FileUtils.touch(new File(TEMP_DIR, name));
  }
}
