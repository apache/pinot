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
package org.apache.pinot.plugin.inputformat.arrow;

import com.google.common.base.Preconditions;
import java.io.Closeable;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryEncoder;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.ipc.message.ArrowBlock;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.pinot.common.utils.ArrowAllocators;
import org.apache.pinot.spi.data.readers.BatchColumnReaderFactory.ColumnBatchConsumer;


/// Reads an Apache Arrow IPC file **one record batch at a time** through the seekable
/// [ArrowFileReader] ([ArrowFileReader#getRecordBlocks()] +
/// [ArrowFileReader#loadRecordBatch]), so peak resident off-heap memory is a single record
/// batch rather than the whole materialised column set. Shared by the per-column
/// [BatchedArrowColumnReader]s created over it: at most one batch is loaded at any instant.
///
/// Peak memory therefore equals the largest record batch, which is a write-time, producer-chosen
/// property — the same memory model as the row-major [ArrowRecordReader]. Reading a column to
/// completion can re-load every batch (Arrow Java loads whole batches). Batch-first scans instead
/// consume all selected columns before moving to the next batch. Dictionary-encoded columns are decoded per batch
/// (mirroring the row-major [ArrowRecordExtractor]); the transient decoded vectors are released
/// when the next batch loads.
///
/// This class is not thread-safe.
final class BatchedArrowFileSource implements Closeable {

  private final RootAllocator _allocator;
  private final FileInputStream _fileInputStream;
  private final ArrowFileReader _reader;
  private final VectorSchemaRoot _root;
  private final List<ArrowBlock> _blocks;
  private final Map<Long, Dictionary> _dictionaries;
  private final Map<String, FieldVector> _vectors;
  private final boolean _extractRawTimeValues;
  // Cumulative first global docId of each batch; length numBatches + 1, last entry == total docs.
  private final int[] _batchStartDoc;
  private int _numIndexedBatches;

  private int _loadedBatchIdx = -1;
  private long _batchGeneration;
  // Decoded vectors for the currently-loaded batch, keyed by column; closed when the next batch loads.
  private final Map<String, FieldVector> _decodedCache = new HashMap<>();

  BatchedArrowFileSource(File dataFile, long allocatorLimit, boolean extractRawTimeValues)
      throws IOException {
    _allocator = ArrowAllocators.newRootAllocator(allocatorLimit);
    _extractRawTimeValues = extractRawTimeValues;
    boolean initialized = false;
    try {
      _fileInputStream = new FileInputStream(dataFile);
      _reader = new ArrowFileReader(_fileInputStream.getChannel(), _allocator);
      _root = _reader.getVectorSchemaRoot();
      _blocks = _reader.getRecordBlocks();
      _dictionaries = _reader.getDictionaryVectors();

      // VectorSchemaRoot.getVector(String) scans the schema. Index its stable vector handles once.
      Map<String, FieldVector> vectors = new LinkedHashMap<>();
      for (Field field : _root.getSchema().getFields()) {
        vectors.putIfAbsent(field.getName(), _root.getVector(field));
      }
      _vectors = Collections.unmodifiableMap(vectors);

      // Fill offsets as batches are read. Opening the file must not read record-batch payloads.
      _batchStartDoc = new int[_blocks.size() + 1];
      initialized = true;
    } finally {
      if (!initialized) {
        closeQuietly();
      }
    }
  }

  int getTotalDocs() {
    // Whole-column random access needs the offsets; a batch-first build learns them in its stats pass.
    try {
      while (_numIndexedBatches < _blocks.size()) {
        loadBatch(_numIndexedBatches);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed reading Arrow record batch " + _numIndexedBatches, e);
    }
    return _batchStartDoc[_blocks.size()];
  }

  int numBatches() {
    return _blocks.size();
  }

  Set<String> getAvailableColumns() {
    return _vectors.keySet();
  }

  boolean extractRawTimeValues() {
    return _extractRawTimeValues;
  }

  int batchStartDoc(int batchIdx) {
    return _batchStartDoc[batchIdx];
  }

  /// Identifies the lifetime of the resident vectors, even when a scan returns to the same batch.
  long batchGeneration() {
    return _batchGeneration;
  }

  long bytesRead() {
    return _reader.bytesRead();
  }

  /// Index of the batch owning `docId` (binary search over the cumulative offsets).
  int batchIndexForDoc(int docId) {
    int lo = 0;
    int hi = _blocks.size() - 1;
    while (lo < hi) {
      int mid = (lo + hi + 1) >>> 1;
      if (_batchStartDoc[mid] <= docId) {
        lo = mid;
      } else {
        hi = mid - 1;
      }
    }
    return lo;
  }

  /// The effective Arrow [Field] of a column — the decoded value field for dictionary-encoded
  /// columns, the raw field otherwise. Used for type predicates without loading any batch data.
  Field effectiveField(String columnName) {
    FieldVector source = _vectors.get(columnName);
    Dictionary dictionary = resolveDictionary(source);
    if (dictionary == null) {
      return source.getField();
    }
    Field valueField = dictionary.getVector().getField();
    return new Field(columnName, valueField.getFieldType(), valueField.getChildren());
  }

  /// Ensure `batchIdx` is the loaded batch, then return the column's [FieldVector] for it
  /// (decoded if dictionary-encoded). The returned vector is valid only until the next batch loads.
  FieldVector columnVector(String columnName, int batchIdx)
      throws IOException {
    loadBatch(batchIdx);
    FieldVector cached = _decodedCache.get(columnName);
    if (cached != null) {
      return cached;
    }
    FieldVector source = _vectors.get(columnName);
    FieldVector decoded = decodeDictionary(source);
    if (decoded == null) {
      // Raw vector owned by the VectorSchemaRoot; refilled in place on the next loadRecordBatch.
      return source;
    }
    _decodedCache.put(columnName, decoded);
    return decoded;
  }

  /// The root owns the encoded batch. Keep only the current column's expanded dictionary values alongside it.
  void visitColumn(String column, int batchIdx, ColumnBatchConsumer consumer)
      throws IOException {
    FieldVector source = _vectors.get(column);
    try (FieldVector decoded = decodeDictionary(source)) {
      consumer.accept(_batchStartDoc[batchIdx],
          new ArrowColumnReader(column, decoded != null ? decoded : source, _extractRawTimeValues));
    }
  }

  @Nullable
  private FieldVector decodeDictionary(FieldVector source) {
    Dictionary dictionary = resolveDictionary(source);
    return dictionary != null ? (FieldVector) DictionaryEncoder.decode(source, dictionary) : null;
  }

  /// The bound dictionary for `source` if it is dictionary-encoded, or `null` otherwise.
  /// Throws if the column is dictionary-encoded but its dictionary is missing from the source.
  @Nullable
  private Dictionary resolveDictionary(FieldVector source) {
    DictionaryEncoding encoding = source.getField().getDictionary();
    if (encoding == null) {
      return null;
    }
    Dictionary dictionary = _dictionaries.get(encoding.getId());
    Preconditions.checkArgument(dictionary != null,
        "Arrow column '%s' is dictionary-encoded (dictionary id %s) but no matching dictionary is present",
        source.getField().getName(), encoding.getId());
    return dictionary;
  }

  int loadBatch(int batchIdx)
      throws IOException {
    if (_loadedBatchIdx != batchIdx) {
      closeDecoded();
      // Sequential reads avoid ArrowFileReader.loadRecordBatch's linear lookup in the footer.
      boolean sequential = _loadedBatchIdx >= 0 && batchIdx == _loadedBatchIdx + 1;
      // Invalidate borrowed vectors before I/O, even if a failed read leaves the Arrow cursor advanced.
      _loadedBatchIdx = -1;
      _batchGeneration++;
      boolean loaded = sequential ? _reader.loadNextBatch() : _reader.loadRecordBatch(_blocks.get(batchIdx));
      if (!loaded) {
        throw new IOException("Missing Arrow record batch " + batchIdx);
      }
      if (batchIdx == _numIndexedBatches) {
        _batchStartDoc[batchIdx + 1] = Math.addExact(_batchStartDoc[batchIdx], _root.getRowCount());
        _numIndexedBatches++;
      }
      _loadedBatchIdx = batchIdx;
    }
    return _root.getRowCount();
  }

  private void closeDecoded() {
    for (FieldVector vector : _decodedCache.values()) {
      try {
        vector.close();
      } catch (Exception ignored) {
        // best effort; the allocator close below is the backstop
      }
    }
    _decodedCache.clear();
  }

  @Override
  public void close()
      throws IOException {
    IOException firstException = null;
    closeDecoded();
    if (_reader != null) {
      try {
        _reader.close();
      } catch (IOException e) {
        firstException = e;
      }
    }
    if (_fileInputStream != null) {
      try {
        _fileInputStream.close();
      } catch (IOException e) {
        if (firstException == null) {
          firstException = e;
        }
      }
    }
    if (_allocator != null) {
      try {
        _allocator.close();
      } catch (Exception e) {
        if (firstException == null) {
          firstException = new IOException("Failed to close Arrow allocator", e);
        }
      }
    }
    if (firstException != null) {
      throw firstException;
    }
  }

  private void closeQuietly() {
    try {
      close();
    } catch (IOException ignored) {
      // constructor cleanup path
    }
  }
}
