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
package org.apache.pinot.segment.local.segment.creator.impl.text;

import java.io.File;
import java.io.IOException;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.HashSet;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.CharArraySet;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.ConcurrentMergeScheduler;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LogByteSizeMergePolicy;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.NRTCachingDirectory;
import org.apache.lucene.util.IOUtils;
import org.apache.pinot.segment.local.realtime.impl.invertedindex.LuceneNRTCachingMergePolicy;
import org.apache.pinot.segment.local.segment.index.text.AbstractTextIndexCreator;
import org.apache.pinot.segment.local.segment.index.text.TextIndexConfigBuilder;
import org.apache.pinot.segment.local.segment.store.TextIndexUtils;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.IndexCreationContext;
import org.apache.pinot.segment.spi.index.TextIndexConfig;
import org.apache.pinot.segment.spi.index.TextIndexConfig.DocIdTranslatorMode;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// This is used to create Lucene based text index.
/// Used for both offline from [org.apache.pinot.segment.local.segment.creator.impl.SegmentColumnarIndexCreator]
/// and realtime from [org.apache.pinot.segment.local.realtime.impl.invertedindex.RealtimeLuceneTextIndex]
///
/// Each document takes the next doc id. A document Lucene rejects, for a term longer than it allows or because the
/// analyzer fails on one of its values, is replaced by a document that holds only its doc id and no text, so it still
/// has one live Lucene document and the documents after it keep their doc ids. A consuming index (`commit` false) then
/// throws a [RejectedTextDocumentException] when the failure comes from the value, or a plain [RuntimeException] when
/// the failure is transient. An immutable index logs a non-transient rejection and builds on, as the segment keeps the
/// row, and rethrows a transient failure, such as an I/O failure in the analyzer: another build can then index the
/// text. Any other failure to add a document is rethrown.
public class LuceneTextIndexCreator extends AbstractTextIndexCreator {
  private static final Logger LOGGER = LoggerFactory.getLogger(LuceneTextIndexCreator.class);
  /// Stored Pinot document ID used by mutable and legacy immutable indexes.
  /// Also the alternate numeric doc-values field when the TEXT column is named "PinotDocID".
  public static final String PINOT_DOC_ID_STORED_FIELD_NAME = "DocID";

  /// Preferred numeric doc-values field holding the Pinot document ID in freshly built immutable indexes.
  /// Used to build the Lucene-to-Pinot mapping; omitted for per-row indexes explicitly configured with Skip.
  public static final String PINOT_DOC_ID_DOC_VALUES_FIELD_NAME = "PinotDocID";

  private final String _textColumn;
  private final boolean _commitOnClose;
  private final boolean _combineAndCleanupFiles;
  private final File _segmentDirectory;
  private final TextIndexConfig _config;
  private final File _indexFile;
  private final LuceneIndexingAnalyzer _indexingAnalyzer;
  private final boolean _reuseMutableIndex;
  // When true, the index is built over the column dictionary (one document per distinct value, fed via add(String)),
  // so the per-row IndexCreator entry points (add(Object, int) / add(Object[], int[])) are no-ops.
  private final boolean _buildOnDictionary;
  private Directory _indexDirectory;
  private IndexWriter _indexWriter;
  private int _nextDocId = 0;

  public static HashSet<String> getDefaultEnglishStopWordsSet() {
    return new HashSet<>(
        Arrays.asList("a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it",
            "no", "not", "of", "on", "or", "such", "that", "the", "their", "then", "than", "there", "these", "they",
            "this", "to", "was", "will", "with", "those"));
  }

  public static final CharArraySet ENGLISH_STOP_WORDS_SET = new CharArraySet(getDefaultEnglishStopWordsSet(), true);

  /// Called by [org.apache.pinot.segment.local.segment.creator.impl.SegmentColumnarIndexCreator]
  /// when building an offline segment. Similar to how it creates per column
  /// dictionary, forward and inverted index, a text index is also created
  /// if text search is enabled on a column.
  /// @param column column name
  /// @param segmentIndexDir segment index directory
  /// @param commit true if the index should be committed (at the end after all documents have
  ///               been added), false if index should not be committed
  /// @param realtimeConversion index creator should create an index using the realtime segment
  /// @param consumerDir consumer dir containing the realtime index, used when realtimeConversion and commit is true
  /// @param mutableToImmutableDocIdMap mutableToImmutableDocIdMap from segment conversion
  /// @param combineAndCleanupFiles true if files should be combined and text index directory should be removed
  /// Note on commit:
  ///               Once [org.apache.pinot.segment.local.segment.creator.impl.SegmentColumnarIndexCreator]
  ///               finishes indexing all documents/rows for the segment, we need to commit and close
  ///               the Lucene index which will internally persist the index on disk, do the necessary
  ///               resource cleanup etc. We commit during
  ///               [org.apache.pinot.segment.spi.index.creator.DictionaryBasedInvertedIndexCreator#seal()]
  ///               and close during
  ///               [org.apache.pinot.segment.spi.index.creator.DictionaryBasedInvertedIndexCreator#close()].
  ///               This lucene index writer is used by both offline and realtime (both during
  ///               indexing in-memory MutableSegment and later during conversion to offline).
  ///               Since realtime segment conversion is again going to go through the offline
  ///               indexing path and will do everything (indexing, commit, close etc), there is
  ///               no need to commit the index from the realtime side. So when the realtime segment
  ///               is destroyed (which is after the realtime segment has been committed and converted
  ///               to offline), we close this lucene index writer to release resources but don't commit.
  /// @param config the text index config
  public LuceneTextIndexCreator(String column, File segmentIndexDir, boolean commit, boolean realtimeConversion,
      @Nullable File consumerDir, boolean mutableSegmentCompacted, @Nullable int[] mutableToImmutableDocIdMap,
      boolean combineAndCleanupFiles, TextIndexConfig config) {
    _textColumn = column;
    _commitOnClose = commit;
    _combineAndCleanupFiles = combineAndCleanupFiles;
    _segmentDirectory = segmentIndexDir;
    _config = config;
    // Dictionary-based indexing only applies to immutable segments (commit == true): offline creation and the
    // realtime-to-offline conversion. A consuming (mutable) segment has no immutable dictionary, so it always builds
    // the per-row index regardless of the flag.
    _buildOnDictionary = config.isBuildOnDictionary() && commit;
    String luceneAnalyzerClass = config.getLuceneAnalyzerClass();
    try {
      // segment generation is always in V1 and later we convert (as part of post creation processing)
      // to V3 if segmentVersion is set to V3 in SegmentGeneratorConfig.
      _indexFile = getV1TextIndexFile(segmentIndexDir);

      // write properties file for the immutable segment
      if (_commitOnClose) {
        TextIndexUtils.writeConfigToPropertiesFile(_indexFile, config);
      }

      _indexingAnalyzer = new LuceneIndexingAnalyzer(TextIndexUtils.getAnalyzer(config));
      IndexWriterConfig indexWriterConfig = new IndexWriterConfig(_indexingAnalyzer);
      indexWriterConfig.setRAMBufferSizeMB(config.getLuceneMaxBufferSizeMB());
      indexWriterConfig.setCommitOnClose(commit);
      indexWriterConfig.setUseCompoundFile(config.isLuceneUseCompoundFile());
      // Preserve merge I/O throttling, which Lucene 10 disables by default.
      ConcurrentMergeScheduler mergeScheduler = new ConcurrentMergeScheduler();
      mergeScheduler.enableAutoIOThrottle();
      indexWriterConfig.setMergeScheduler(mergeScheduler);

      // Also, for the realtime segment, we set the OpenMode to CREATE to ensure that any existing artifacts
      // will be overwritten. This is necessary because the realtime segment can be created multiple times
      // during a server crash and restart scenario. If the existing artifacts are appended to, the realtime
      // query results will be accurate, but after segment conversion the mapping file generated will be loaded
      // for only the first numDocs lucene docIds, which can cause IndexOutOfBounds errors.
      if (!_commitOnClose && config.isReuseMutableIndex()) {
        indexWriterConfig.setOpenMode(IndexWriterConfig.OpenMode.CREATE);
      }

      // To reuse the mutable text index, it must be:
      // 1. Not the realtime index, i.e. commit is set to true
      // 2. Happens during realtime segment conversion
      // 3. Mutable segment not compacted
      // 4. Not a dictionary-based index: the mutable index is per-row, so a dictionary-based immutable index must be
      //    rebuilt from the sealed dictionary rather than reusing the mutable index.
      _reuseMutableIndex = config.isReuseMutableIndex() && commit && realtimeConversion && !mutableSegmentCompacted
          && !_buildOnDictionary;
      if (_reuseMutableIndex) {
        LOGGER.info("Reusing the realtime lucene index for segment {} and column {}", segmentIndexDir, column);
        indexWriterConfig.setOpenMode(IndexWriterConfig.OpenMode.CREATE_OR_APPEND);
        convertMutableSegment(segmentIndexDir, consumerDir, mutableToImmutableDocIdMap, indexWriterConfig);
        return;
      }

      if (!_commitOnClose && config.getLuceneNRTCachingDirectoryMaxBufferSizeMB() > 0) {
        // For realtime index, use NRTCachingDirectory to reduce the number of open files. This buffers the
        // flushes triggered by the near real-time refresh and writes them to disk when the buffer is full,
        // reducing the number of small writes.
        int bufSize = config.getLuceneNRTCachingDirectoryMaxBufferSizeMB();
        LOGGER.info(
            "Using NRTCachingDirectory for realtime lucene index for segment {} and column {} with buffer size: {}MB",
            segmentIndexDir, column, bufSize);
        NRTCachingDirectory dir = new NRTCachingDirectory(FSDirectory.open(_indexFile.toPath()), bufSize, bufSize);
        indexWriterConfig.setMergePolicy(new LuceneNRTCachingMergePolicy(dir));
        _indexDirectory = dir;
      } else {
        // LogByteSizeMergePolicy doesn't seem to guarantee that document order is preserved,
        // but it produces sequential ids way more often than default TieredMergePolicy
        // This is used by StarTree Json index
        if (config.isUseLogByteSizeMergePolicy()) {
          indexWriterConfig.setMergePolicy(new LogByteSizeMergePolicy());
        }

        _indexDirectory = FSDirectory.open(_indexFile.toPath());
      }
      _indexWriter = new IndexWriter(_indexDirectory, indexWriterConfig);
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException(
          "Failed to instantiate " + luceneAnalyzerClass + " lucene analyzer for column: " + column, e);
    } catch (Exception e) {
      throw new RuntimeException(
          "Caught exception while instantiating the LuceneTextIndexCreator for column: " + column, e);
    }
  }

  /// @param column column name
  /// @param segmentIndexDir segment index directory
  /// @param commit true if the index should be committed
  /// @param realtimeConversion index creator should create an index using the realtime segment
  /// @param consumerDir consumer dir containing the realtime index
  /// @param mutableToImmutableDocIdMap mutableToImmutableDocIdMap from segment conversion
  /// @param config the text index config
  public LuceneTextIndexCreator(String column, File segmentIndexDir, boolean commit, boolean realtimeConversion,
      @Nullable File consumerDir, @Nullable int[] mutableToImmutableDocIdMap, TextIndexConfig config) {
    this(column, segmentIndexDir, commit, realtimeConversion, consumerDir, false, mutableToImmutableDocIdMap, false,
        config);
  }

  public LuceneTextIndexCreator(IndexCreationContext context, TextIndexConfig indexConfig) {
    this(context.getFieldSpec().getName(), context.getIndexDir(), context.isTextCommitOnClose(),
        context.isRealtimeConversion(), context.getConsumerDir(), context.isMutableSegmentCompacted(),
        context.getMutableToImmutableDocIdMap(), indexConfig.isStoreInSegmentFile(), indexConfig);
  }

  public IndexWriter getIndexWriter() {
    return _indexWriter;
  }

  /// Returns the analyzer configured for the index, to analyze queries with. [#close] and [#abort] close it along with
  /// the index writer.
  public Analyzer getAnalyzer() {
    return _indexingAnalyzer.getDelegate();
  }

  /// Copy the mutable lucene index files to create an immutable lucene index
  /// @param segmentIndexDir segment index directory
  /// @param mutableToImmutableDocIdMap mutableToImmutableDocIdMap from segment conversion
  /// @param indexWriterConfig indexWriterConfig
  private void convertMutableSegment(File segmentIndexDir, File consumerDir, @Nullable int[] mutableToImmutableDocIdMap,
      IndexWriterConfig indexWriterConfig) {
    try {
      // Copy the mutable index to the v1 index location
      File dest = getV1TextIndexFile(segmentIndexDir);
      File mutableDir = getMutableIndexDir(segmentIndexDir, consumerDir);
      // Remove any stale Lucene files left over at the destination from a prior crashed or killed
      // conversion attempt. Otherwise FileUtils.copyDirectory preserves dest-only files, and
      // CREATE_OR_APPEND below folds those stale segments into the merged index, inflating
      // Lucene numDocs past the segment's totalDocs and causing AIOOB in DocIdTranslator at query time.
      if (dest.exists()) {
        FileUtils.deleteDirectory(dest);
      }
      FileUtils.copyDirectory(mutableDir, dest);

      // Remove the copied write.lock file
      File writeLock = new File(dest, "write.lock");
      FileUtils.delete(writeLock);

      // Call .forceMerge(1) on the copied index as the mutable index will likely contain many Lucene segments
      try (Directory destDirectory = FSDirectory.open(dest.toPath());
          IndexWriter indexWriter = new IndexWriter(destDirectory, indexWriterConfig)) {
        indexWriter.forceMerge(1, true);
        indexWriter.commit();
        buildMappingFile(segmentIndexDir, _textColumn, destDirectory, mutableToImmutableDocIdMap);
      } catch (Exception e) {
        throw new RuntimeException("Failed to build the mapping file during segment conversion", e);
      }
    } catch (IOException e) {
      throw new RuntimeException("Failed to convert the mutable lucene index: " + e);
    }
  }

  /// Build a mapping from final Lucene ids to Pinot ids, applying mutable-to-immutable remapping during conversion.
  /// New immutable indexes persist either the mapping or a verified Skip setting for Pinot 1.4.0 and later readers.
  /// @param segmentIndexDir segment index directory
  /// @param column column name
  /// @param directory directory of the index
  /// @param mutableToImmutableDocIdMap mutableToImmutableDocIdMap from segment conversion
  private void buildMappingFile(File segmentIndexDir, String column, Directory directory,
      @Nullable int[] mutableToImmutableDocIdMap)
      throws IOException {
    if (!_buildOnDictionary && _config.getDocIdTranslatorMode() == DocIdTranslatorMode.Skip) {
      return;
    }
    try (IndexReader indexReader = DirectoryReader.open(directory)) {
      int numDocs = indexReader.numDocs();
      int length = Integer.BYTES * numDocs;
      File docIdMappingFile = new File(SegmentDirectoryPaths.findSegmentDirectory(segmentIndexDir),
          column + V1Constants.Indexes.LUCENE_TEXT_INDEX_DOCID_MAPPING_FILE_EXTENSION);
      String desc = "Text index docId mapping buffer: " + column;
      boolean isIdentityMapping;
      try (PinotDataBuffer buffer = PinotDataBuffer.mapFile(docIdMappingFile, /* readOnly */ false, 0, length,
          ByteOrder.LITTLE_ENDIAN, desc)) {
        isIdentityMapping = TextIndexUtils.fillDocIdMapping(indexReader, buffer, numDocs, mutableToImmutableDocIdMap);
      } catch (Exception e) {
        throw new RuntimeException(
            "Caught exception while building mutable to immutable doc id mapping for text index column: " + column, e);
      }
      if (!_reuseMutableIndex || _config.getDocIdTranslatorMode() == DocIdTranslatorMode.TryOptimize) {
        if (isIdentityMapping) {
          FileUtils.delete(docIdMappingFile);
        }
        DocIdTranslatorMode mode = isIdentityMapping ? DocIdTranslatorMode.Skip : DocIdTranslatorMode.Default;
        TextIndexConfig newConfig = new TextIndexConfigBuilder(_config).withDocIdTranslatorMode(mode.name()).build();
        TextIndexUtils.writeConfigToPropertiesFile(_indexFile, newConfig);
      }
    }
  }

  @Override
  public void add(Object value, int dictId) {
    // In dictionary mode the index is built once from the dictionary (via add(String)); ignore the per-row callbacks.
    if (_buildOnDictionary) {
      return;
    }
    super.add(value, dictId);
  }

  @Override
  public void add(Object[] values, @Nullable int[] dictIds) {
    if (_buildOnDictionary) {
      return;
    }
    super.add(values, dictIds);
  }

  @Override
  public void add(String document) {
    if (_reuseMutableIndex) {
      return; // no-op
    }

    // text index on SV column
    int docId = _nextDocId++;
    Document docToIndex = new Document();
    docToIndex.add(new TextField(_textColumn, document, Field.Store.NO));
    addDocIdFields(docToIndex, docId);
    try {
      _indexWriter.addDocument(docToIndex);
    } catch (Exception e) {
      handleAddFailure(docId, e);
    }
  }

  @Override
  public void add(String[] documents, int length) {
    if (_reuseMutableIndex) {
      return; // no-op
    }

    int docId = _nextDocId++;
    Document docToIndex = new Document();

    // Whenever multiple fields with the same name appear in one document, both the
    // inverted index and term vectors will logically append the tokens of the
    // field to one another, in the order the fields were added.
    for (int i = 0; i < length; i++) {
      docToIndex.add(new TextField(_textColumn, documents[i], Field.Store.NO));
    }
    addDocIdFields(docToIndex, docId);

    try {
      _indexWriter.addDocument(docToIndex);
    } catch (Exception e) {
      handleAddFailure(docId, e);
    }
  }

  /// Handles a failure to add the document with `docId`. When Lucene rejected the document, adds one that holds only
  /// `docId` in its place, and returns if an immutable index can build on without the text. Rethrows the failure in all
  /// other cases. A failure that is not a rejection adds nothing, as Lucene can also fail after adding the document.
  private void handleAddFailure(int docId, Exception failure) {
    String errorMessage =
        "Caught exception while adding document: " + docId + " to the Lucene index for column: " + _textColumn;
    if (!LuceneIndexingAnalyzer.isRejectedDocument(failure)) {
      throw new RuntimeException(errorMessage, failure);
    }
    Document placeholder = new Document();
    addDocIdFields(placeholder, docId);
    try {
      _indexWriter.addDocument(placeholder);
    } catch (Exception e) {
      failure.addSuppressed(e);
      throw new RuntimeException(errorMessage, failure);
    }
    if (LuceneIndexingAnalyzer.isTransientFailure(failure)) {
      throw new RuntimeException(errorMessage, failure);
    }
    if (!_commitOnClose) {
      throw new RejectedTextDocumentException(errorMessage, failure);
    }
    LOGGER.warn("{}, added a document without text in its place", errorMessage, failure);
  }

  private void addDocIdFields(Document document, int docId) {
    if (!_commitOnClose) {
      // Mutable indexes retain the stored field for existing readers and segment conversion.
      document.add(new StoredField(PINOT_DOC_ID_STORED_FIELD_NAME, docId));
    } else if (_buildOnDictionary || _config.getDocIdTranslatorMode() != DocIdTranslatorMode.Skip) {
      // Dictionary IDs must survive Lucene merges even when the per-row translator is configured with Skip.
      // Avoid sharing the numeric field with the TEXT column, including empty multi-value documents.
      String fieldName = _textColumn.equals(PINOT_DOC_ID_DOC_VALUES_FIELD_NAME)
          ? PINOT_DOC_ID_STORED_FIELD_NAME
          : PINOT_DOC_ID_DOC_VALUES_FIELD_NAME;
      document.add(new NumericDocValuesField(fieldName, docId));
    }
  }

  @Override
  public void seal() {
    if (_reuseMutableIndex) {
      return;  // no-op
    }
    try {
      // Do this one time operation of combining the multiple lucene index files (if any)
      // into a single index file. Based on flush threshold and size of data, Lucene
      // can create index in multiple files and then uses a merge criteria to decide
      // if a single compound file (similar to Pinot's V3 format) should be created
      // holding all the index data.
      // Depending on the size of data, flush threshold (during index building) and the
      // outcome of Lucene's internal merge criteria, the final lucene index can have
      // multiple files. Since these files will be kept opened during segment load/mmap,
      // we want to minimize the number of situations that can lead to "too many open files"
      // error.
      // Of course, there is a worst case where there could be a table with 20k segments
      // and each segment has 3 TEXT columns, thus 3 Lucene indexes. So even with a compound
      // file, we are likely to exhaust the number of open file descriptors. In future, we
      // should probably explore a global lucene index (a single index for all TEXT columns)
      // as opposed to per column index.
      _indexWriter.forceMerge(1);
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while sealing the Lucene index for column: " + _textColumn, e);
    }
  }

  /// Combines all text index files into a single file and removes the text index directory.
  /// This method is called only when \_combineAndCleanupFiles is true.
  private void combineAndCleanupTextIndexFiles()
      throws IOException {
    // Combine all the Text Index Files into a single file named {column}.text in the segment directory
    String outputFilePath = new File(_segmentDirectory,
        _textColumn + V1Constants.Indexes.LUCENE_COMBINE_TEXT_INDEX_FILE_EXTENSION).getAbsolutePath();

    // Find the lucene text index directory first
    File textIndexFile = SegmentDirectoryPaths.findTextIndexIndexFile(_segmentDirectory, _textColumn);
    if (textIndexFile != null && textIndexFile.exists()) {
      LuceneTextIndexCombined.combineLuceneIndexFiles(textIndexFile, outputFilePath, _segmentDirectory, _textColumn);
    } else {
      LOGGER.warn("Text index directory not found for combining: {}", _textColumn);
    }

    // Delete the lucene text index directory
    if (textIndexFile != null && textIndexFile.exists()) {
      try {
        FileUtils.deleteDirectory(textIndexFile);
        LOGGER.info("Successfully deleted Lucene text index directory: {}", textIndexFile.getAbsolutePath());
      } catch (IOException e) {
        LOGGER.warn("Failed to delete Lucene text index directory: {}", textIndexFile.getAbsolutePath(), e);
      }
    } else {
      LOGGER.warn("Text index directory not found or does not exist for column: {}", _textColumn);
    }

    // Delete the lucene mapping file if it exists
    File docIdMappingFile = new File(SegmentDirectoryPaths.findSegmentDirectory(_segmentDirectory),
        _textColumn + V1Constants.Indexes.LUCENE_TEXT_INDEX_DOCID_MAPPING_FILE_EXTENSION);
    if (docIdMappingFile.exists()) {
      try {
        FileUtils.delete(docIdMappingFile);
        LOGGER.info("Successfully deleted Lucene text index mapping file: {}", docIdMappingFile.getAbsolutePath());
      } catch (IOException e) {
        LOGGER.warn("Failed to delete Lucene text index mapping file: {}", docIdMappingFile.getAbsolutePath(), e);
      }
    }
  }

  /// Discards an incomplete build without committing the writer or publishing a combined index file.
  public void abort()
      throws IOException {
    if (!_reuseMutableIndex) {
      IOUtils.close(_indexWriter::rollback, _indexDirectory, _indexingAnalyzer);
    }
  }

  @Override
  public void close()
      throws IOException {
    if (_reuseMutableIndex) {
      return;  // no-op
    }
    try {
      // based on the commit flag set in IndexWriterConfig, this will decide to commit or not
      _indexWriter.close();
      if (_commitOnClose) {
        // Older readers require the final mapping or verified Skip setting when the stored DocID is absent.
        buildMappingFile(_segmentDirectory, _textColumn, _indexDirectory, null);
      }
      _indexDirectory.close();
    } catch (Exception e) {
      throw new RuntimeException("Caught exception while closing the Lucene index for column: " + _textColumn, e);
    } finally {
      _indexingAnalyzer.close();
      // remove leftover write.lock file, as well as artifacts from .commit() being called on the realtime index
      if (!_commitOnClose) {
        FileUtils.deleteQuietly(_indexFile);
      }
      // Combine files and cleanup directory only if flag is set
      if (_combineAndCleanupFiles) {
        combineAndCleanupTextIndexFiles();
      }
    }
  }

  private File getV1TextIndexFile(File indexDir) {
    String luceneIndexDirectory = _textColumn + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION;
    return new File(indexDir, luceneIndexDirectory);
  }

  private File getMutableIndexDir(File indexDir, File consumerDir) {
    String segmentName = getSegmentName(indexDir);
    return new File(new File(consumerDir, segmentName),
        _textColumn + V1Constants.Indexes.LUCENE_V912_TEXT_INDEX_FILE_EXTENSION);
  }

  private String getSegmentName(File indexDir) {
    // tmpSegmentName format: tmp-tableName__9__1__20240227T0254Z-1709002522086
    String tmpSegmentName = indexDir.getParentFile().getName();
    return tmpSegmentName.substring(tmpSegmentName.indexOf("tmp-") + 4, tmpSegmentName.lastIndexOf('-'));
  }

  public int getNumDocs() {
    return _nextDocId;
  }
}
