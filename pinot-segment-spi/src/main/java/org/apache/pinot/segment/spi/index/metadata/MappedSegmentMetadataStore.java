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
package org.apache.pinot.segment.spi.index.metadata;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.Interner;
import com.google.common.collect.Interners;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.zip.CRC32C;
import javax.annotation.Nullable;
import org.apache.commons.configuration2.Configuration;
import org.apache.commons.configuration2.PropertiesConfiguration;
import org.apache.commons.configuration2.ex.ConfigurationException;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.index.IndexService;
import org.apache.pinot.segment.spi.index.IndexType;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.table.FieldConfig.EncodingType;
import org.apache.pinot.spi.data.ComplexFieldSpec;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.env.CommonsConfigurationUtils;
import org.apache.pinot.spi.utils.ByteArray;
import org.apache.pinot.spi.utils.ColumnNameInterner;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.ReadMode;

/// Versioned, file-backed metadata for a sealed segment. The source `metadata.properties` remains the canonical
/// representation for old readers and preprocessing.
///
/// The big-endian file starts with a 72-byte header. Its first 64 bytes hold the magic, format version, total length,
/// source `metadata.properties` and `index_map` length/CRC fingerprints, registered index IDs, payload CRC,
/// segment-property blob reference, column count, and record-table bounds; the rest is padding. Sorted columns occupy
/// fixed 256-byte records (200 bytes of fields, then padding), followed by variable blobs; each blob reference is an
/// absolute 32-bit offset and length. Numeric column statistics are read directly from the
/// backing buffer. The column layout retains names and reusable [FieldSpec] references on heap.
///
/// A stale or corrupt sidecar is rebuilt from the canonical source and replaced locally, using atomic rename where
/// supported. Change `VERSION` whenever the encoding or the values derived from canonical metadata change;
/// unsupported versions are rebuilt rather than migrated.
///
/// Buffer reads synchronize with [#close()], so a read after close throws instead of touching unmapped memory.
/// Min/max reads are the exception: pruning runs them per segment for every query, and a shared monitor there
/// contends across concurrent queries. They only check that the store is open, so the owner must not close it while
/// they can run. Serving segments close it together with their index buffers after readers release the segment.
final class MappedSegmentMetadataStore implements Closeable {
  static final String FILE_NAME = "segment_metadata.bin";
  private static final String TEMP_FILE_PREFIX = ".segment_metadata.";
  private static final String TEMP_FILE_SUFFIX = ".tmp";

  static boolean isSidecarFileName(String fileName) {
    return FILE_NAME.equals(fileName) || isTempFileName(fileName);
  }

  static boolean isTempFileName(String fileName) {
    return fileName.startsWith(TEMP_FILE_PREFIX) && fileName.endsWith(TEMP_FILE_SUFFIX);
  }

  private static final int MAGIC = 0x504d4431; // PMD1
  // Version 2 added the 72-byte header and 192-byte records; version 3 added transform provenance to each record.
  private static final int VERSION = 3;
  // A mapped sidecar starts on a page boundary. With a 72-byte header and 256-byte records, each record's min/max
  // fields (bytes 56 to 87) then start on a 64-byte boundary, so pruning reads one cache line per column instead of
  // sometimes two. Heap read mode copies the file into memory that may be less aligned.
  static final int HEADER_SIZE = 72;
  static final int RECORD_SIZE = 256;

  static final int NAME = 0;
  static final int FIELD_SPEC = 8;
  static final int TOTAL_DOCS = 16;
  static final int CARDINALITY = 20;
  static final int FLAGS = 24;
  static final int ENCODING = 28;
  static final int SHORTEST = 32;
  static final int LONGEST = 36;
  static final int TOTAL_ENTRIES = 40;
  static final int MAX_MV = 44;
  static final int MAX_ROW = 48;
  static final int BITS = 52;
  static final int MIN_TAG = 56;
  static final int MIN_RAW = 60;
  static final int MIN_BLOB = 68;
  static final int MAX_TAG = 76;
  static final int MAX_RAW = 80;
  static final int MAX_BLOB = 88;
  static final int PARTITION_FUNCTION = 96;
  static final int PARTITIONS = 104;
  static final int PARENT = 112;
  static final int SPARSE_KEYS = 120;
  static final int SPARSE_MULTI_VALUE_KEYS = 128;
  static final int SPARSE_KEY_TYPES = 136;
  static final int RAW_UNCOMPRESSED_SIZE = 144;
  static final int DICTIONARY_UNCOMPRESSED_SIZE = 152;
  static final int COMPRESSION_TYPE = 160;
  static final int INDEXES = 168;
  static final int INDEX_COUNT = 176;
  // Added in version 3. Older sidecars lack transform provenance and are rebuilt.
  static final int TRANSFORM_FUNCTION = 180;
  static final int TRANSFORM_PROVENANCE_VERSION = 188;
  static final int TRANSFORM_FINGERPRINT = 192;

  static final int HAS_DICTIONARY = 1;
  static final int SORTED = 1 << 1;
  static final int NON_NULL = 1 << 2;
  static final int INVALID_MIN_MAX = 1 << 3;
  static final int ASCII = 1 << 4;
  static final int AUTO_GENERATED = 1 << 5;

  private static final int NO_VALUE = 0;
  private static final int INT_VALUE = 1;
  private static final int LONG_VALUE = 2;
  private static final int FLOAT_VALUE = 3;
  private static final int DOUBLE_VALUE = 4;
  private static final int DECIMAL_VALUE = 5;
  private static final int STRING_VALUE = 6;
  private static final int BYTES_VALUE = 7;

  private static final Interner<FieldSpec> FIELD_SPECS = Interners.newWeakInterner();
  private static final Interner<ColumnLayout> COLUMN_LAYOUTS = Interners.newWeakInterner();

  private final PinotDataBuffer _buffer;
  private final ColumnLayout _columns;
  private final int _tableOffset;
  private final int _segmentConfigOffset;
  private final int _segmentConfigLength;
  // Big-endian view of the column records, so min/max reads skip the PinotDataBuffer wrapper. It shares the mapping,
  // so it must not be read after close.
  private final ByteBuffer _records;
  // Written under the monitor by close(). Min/max reads check it without the monitor, which still rejects reads
  // ordered after close. Making it volatile could not stop a read that races with close either, and on AArch64 it would
  // make every pruning check an acquire load.
  private boolean _closed;

  private MappedSegmentMetadataStore(PinotDataBuffer buffer, ColumnLayout columns, int tableOffset,
      int segmentConfigOffset, int segmentConfigLength) {
    _buffer = buffer;
    _columns = columns;
    _tableOffset = tableOffset;
    _segmentConfigOffset = segmentConfigOffset;
    _segmentConfigLength = segmentConfigLength;
    _records = buffer.toDirectByteBuffer(tableOffset, columns._names.length * RECORD_SIZE, ByteOrder.BIG_ENDIAN);
  }

  static SegmentMetadataImpl.EagerSnapshot captureEagerSnapshot(File indexDir)
      throws IOException, ConfigurationException {
    File source = SegmentDirectoryPaths.findMetadataFile(indexDir);
    if (source == null) {
      throw new IOException("Missing metadata.properties in " + indexDir);
    }
    byte[] propertiesBytes = Files.readAllBytes(source.toPath());
    File indexMap = findIndexMap(indexDir);
    byte[] indexMapBytes = indexMap != null ? Files.readAllBytes(indexMap.toPath()) : null;
    IndexService indexService = IndexService.getInstance();
    Fingerprint propertiesFingerprint = Fingerprint.of(propertiesBytes);
    Fingerprint indexMapFingerprint = indexMapFingerprint(indexMapBytes, indexService);
    PropertiesConfiguration config =
        CommonsConfigurationUtils.fromInputStream(new ByteArrayInputStream(propertiesBytes));
    PropertiesConfiguration mapConfig = indexMapBytes != null
        ? CommonsConfigurationUtils.fromInputStream(new ByteArrayInputStream(indexMapBytes)) : null;
    SegmentMetadataImpl metadata = new SegmentMetadataImpl(indexDir, config, mapConfig, indexService);
    // The parsed objects came from the captured bytes. Do not use them for a rebuild if the registry changed while
    // parsing; open() independently checks that both canonical files still match before using this snapshot.
    boolean reusable = indexService == IndexService.getInstance()
        && indexMapFingerprint.sameAs(indexMapFingerprint(indexMapBytes, indexService));
    return new SegmentMetadataImpl.EagerSnapshot(metadata, reusable ? config : null, propertiesFingerprint._length,
        propertiesFingerprint._crc, indexMapFingerprint._length, indexMapFingerprint._crc, indexService, reusable);
  }

  static MappedSegmentMetadataStore open(File indexDir, ReadMode readMode)
      throws IOException, ConfigurationException {
    return open(indexDir, readMode, null);
  }

  static MappedSegmentMetadataStore open(File indexDir, ReadMode readMode,
      @Nullable SegmentMetadataImpl.EagerSnapshot eagerSnapshot)
      throws IOException, ConfigurationException {
    File source = SegmentDirectoryPaths.findMetadataFile(indexDir);
    if (source == null) {
      throw new IOException("Missing metadata.properties in " + indexDir);
    }
    File sidecar = new File(indexDir, FILE_NAME);
    boolean rebuilt = false;
    for (int attempt = 0; attempt < 3; attempt++) {
      IndexService indexService = IndexService.getInstance();
      Fingerprint propertiesFingerprint = Fingerprint.of(source);
      Fingerprint indexMapFingerprint = indexMapFingerprint(indexDir, indexService);
      // The validated heap copy is transient; the store retains only the buffer and shared column layout.
      byte[] bytes = readValid(sidecar, propertiesFingerprint, indexMapFingerprint);
      if (bytes == null) {
        writeAtomically(sidecar,
            build(indexDir, propertiesFingerprint, indexMapFingerprint, indexService, eagerSnapshot));
        rebuilt = true;
        bytes = readValid(sidecar, propertiesFingerprint, indexMapFingerprint);
        if (bytes == null) {
          continue;
        }
      }
      PinotDataBuffer buffer = readMode == ReadMode.heap
          ? PinotDataBuffer.loadFile(sidecar, 0, bytes.length, ByteOrder.BIG_ENDIAN, "segment metadata")
          : PinotDataBuffer.mapFile(sidecar, true, 0, bytes.length, ByteOrder.BIG_ENDIAN, "segment metadata");
      boolean keepBuffer = false;
      try {
        // Another loader may atomically replace the sidecar between validation and opening it. Check the exact
        // buffer bytes and canonical inputs before publishing a view. The header alone cannot prove the bytes match.
        if (!matchesBuffer(buffer, bytes) || !propertiesFingerprint.sameAs(Fingerprint.of(source))
            || indexService != IndexService.getInstance()
            || !indexMapFingerprint.sameAs(indexMapFingerprint(indexDir, indexService))) {
          continue;
        }
        ByteBuffer header = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
        int count = header.getInt(52);
        int tableOffset = header.getInt(56);
        String[] names = new String[count];
        FieldSpec[] fieldSpecs = new FieldSpec[count];
        for (int i = 0; i < count; i++) {
          int record = tableOffset + i * RECORD_SIZE;
          names[i] = ColumnNameInterner.intern(readString(bytes, header.getInt(record + NAME),
              header.getInt(record + NAME + 4)));
          FieldSpec parsed = JsonUtils.stringToObject(readString(bytes, header.getInt(record + FIELD_SPEC),
              header.getInt(record + FIELD_SPEC + 4)), FieldSpec.class);
          fieldSpecs[i] = parsed instanceof ComplexFieldSpec ? parsed : FIELD_SPECS.intern(parsed);
        }
        ColumnLayout columns = COLUMN_LAYOUTS.intern(new ColumnLayout(names, fieldSpecs));
        MappedSegmentMetadataStore store = new MappedSegmentMetadataStore(buffer, columns, tableOffset,
            header.getInt(44), header.getInt(48));
        keepBuffer = true;
        return store;
      } catch (IOException | RuntimeException e) {
        if (!rebuilt) {
          // A checksum-valid older sidecar can still contain FieldSpec JSON this reader cannot parse. Rebuild it
          // once from canonical metadata instead of falling back to eager on every load.
          writeAtomically(sidecar,
              build(indexDir, propertiesFingerprint, indexMapFingerprint, indexService, eagerSnapshot));
          rebuilt = true;
          continue;
        }
        throw new IOException("Invalid field specs in mapped segment metadata: " + sidecar, e);
      } finally {
        if (!keepBuffer) {
          buffer.close();
        }
      }
    }
    throw new IOException("Metadata changed while opening segment: " + indexDir);
  }

  private static boolean matchesBuffer(PinotDataBuffer buffer, byte[] bytes) {
    if (buffer.size() != bytes.length) {
      return false;
    }
    byte[] block = new byte[Math.min(8192, bytes.length)];
    for (int offset = 0; offset < bytes.length; offset += block.length) {
      int length = Math.min(block.length, bytes.length - offset);
      buffer.copyTo(offset, block, 0, length);
      for (int i = 0; i < length; i++) {
        if (block[i] != bytes[offset + i]) {
          return false;
        }
      }
    }
    return true;
  }

  int size() {
    return _columns._names.length;
  }

  String name(int ordinal) {
    return _columns._names[ordinal];
  }

  int ordinal(String column) {
    return Arrays.binarySearch(_columns._names, column);
  }

  synchronized int getInt(int ordinal, int offset) {
    ensureOpen();
    return _buffer.getInt((long) _tableOffset + (long) ordinal * RECORD_SIZE + offset);
  }

  synchronized long getLong(int ordinal, int offset) {
    ensureOpen();
    return _buffer.getLong((long) _tableOffset + (long) ordinal * RECORD_SIZE + offset);
  }

  boolean flag(int ordinal, int flag) {
    return (getInt(ordinal, FLAGS) & flag) != 0;
  }

  @Nullable
  String string(int ordinal, int field) {
    byte[] bytes = blob(ordinal, field);
    return bytes != null ? new String(bytes, StandardCharsets.UTF_8) : null;
  }

  @Nullable
  synchronized byte[] blob(int ordinal, int field) {
    int offset = getInt(ordinal, field);
    if (offset < 0) {
      return null;
    }
    int length = getInt(ordinal, field + 4);
    byte[] bytes = new byte[length];
    _buffer.copyTo(offset, bytes);
    return bytes;
  }

  FieldSpec fieldSpec(int ordinal) {
    return _columns._fieldSpecs[ordinal];
  }

  /// Returns the column minimum or maximum. Fixed-width values are read without the monitor; see the class comment.
  @Nullable
  Comparable<?> value(int ordinal, boolean minimum) {
    int recordOffset = openRecordOffset(ordinal);
    int tag = _records.getInt(recordOffset + (minimum ? MIN_TAG : MAX_TAG));
    long raw = _records.getLong(recordOffset + (minimum ? MIN_RAW : MAX_RAW));
    int blobField = minimum ? MIN_BLOB : MAX_BLOB;
    switch (tag) {
      case NO_VALUE:
        return null;
      case INT_VALUE:
        return (int) raw;
      case LONG_VALUE:
        return raw;
      case FLOAT_VALUE:
        return Float.intBitsToFloat((int) raw);
      case DOUBLE_VALUE:
        return Double.longBitsToDouble(raw);
      case DECIMAL_VALUE:
        return new BigDecimal(string(ordinal, blobField));
      case STRING_VALUE:
        return string(ordinal, blobField);
      case BYTES_VALUE:
        return new ByteArray(blob(ordinal, blobField));
      default:
        throw new IllegalStateException("Invalid value tag: " + tag);
    }
  }

  /// Checks a predicate range against fixed-width bounds without the monitor; see the class comment.
  boolean isOutsideRange(int ordinal, @Nullable Comparable<?> lowerBound, boolean lowerInclusive,
      @Nullable Comparable<?> upperBound, boolean upperInclusive) {
    int recordOffset = openRecordOffset(ordinal);
    return (upperBound != null && isOutsideBound(recordOffset, upperBound, upperInclusive, true))
        || (lowerBound != null && isOutsideBound(recordOffset, lowerBound, lowerInclusive, false));
  }

  private boolean isOutsideBound(int recordOffset, Comparable<?> endpoint, boolean inclusive, boolean minimum) {
    int tag = _records.getInt(recordOffset + (minimum ? MIN_TAG : MAX_TAG));
    if (tag == NO_VALUE) {
      return false;
    }
    long raw = _records.getLong(recordOffset + (minimum ? MIN_RAW : MAX_RAW));
    int comparison = compareBound(endpoint, tag, raw);
    return (minimum ? comparison < 0 : comparison > 0) || (comparison == 0 && !inclusive);
  }

  /// Checks IN values against fixed-width bounds without the monitor; see the class comment.
  boolean isOutsideValues(int ordinal, List<? extends Comparable<?>> values) {
    if (values.isEmpty()) {
      return true;
    }
    int recordOffset = openRecordOffset(ordinal);
    int minTag = _records.getInt(recordOffset + MIN_TAG);
    int maxTag = _records.getInt(recordOffset + MAX_TAG);
    long min = _records.getLong(recordOffset + MIN_RAW);
    long max = _records.getLong(recordOffset + MAX_RAW);
    for (Comparable<?> endpoint : values) {
      if ((minTag == NO_VALUE || compareBound(endpoint, minTag, min) >= 0)
          && (maxTag == NO_VALUE || compareBound(endpoint, maxTag, max) <= 0)) {
        return false;
      }
    }
    return true;
  }

  private static int compareBound(Comparable<?> endpoint, int tag, long raw) {
    switch (tag) {
      case INT_VALUE:
        return Integer.compare((Integer) endpoint, (int) raw);
      case LONG_VALUE:
        return Long.compare((Long) endpoint, raw);
      case FLOAT_VALUE:
        return Float.compare((Float) endpoint, Float.intBitsToFloat((int) raw));
      case DOUBLE_VALUE:
        return Double.compare((Double) endpoint, Double.longBitsToDouble(raw));
      default:
        throw new IllegalStateException("Unexpected fixed-width bound tag: " + tag);
    }
  }

  synchronized PropertiesConfiguration segmentConfiguration()
      throws IOException, ConfigurationException {
    ensureOpen();
    byte[] bytes = new byte[_segmentConfigLength];
    _buffer.copyTo(_segmentConfigOffset, bytes);
    // Values were already split by the source parser. A second delimiter pass would change escaped commas.
    PropertiesConfiguration config = CommonsConfigurationUtils.fromInputStream(null, false, null);
    try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes))) {
      int count = input.readInt();
      for (int i = 0; i < count; i++) {
        String key = readString(input);
        int valueCount = input.readInt();
        if (valueCount == 1) {
          config.setProperty(key, readString(input));
        } else {
          List<String> values = new ArrayList<>(valueCount);
          for (int j = 0; j < valueCount; j++) {
            values.add(readString(input));
          }
          config.setProperty(key, values);
        }
      }
    }
    return config;
  }

  @Override
  public synchronized void close()
      throws IOException {
    if (_closed) {
      return;
    }
    _closed = true;
    _buffer.close();
  }

  private void ensureOpen() {
    if (_closed) {
      throw new IllegalStateException("Mapped segment metadata is closed");
    }
  }

  /// Checks that the store is open and returns the record's offset in [#_records].
  private int openRecordOffset(int ordinal) {
    ensureOpen();
    return ordinal * RECORD_SIZE;
  }

  private static byte[] build(File indexDir, Fingerprint propertiesFingerprint, Fingerprint indexMapFingerprint,
      IndexService indexService, @Nullable SegmentMetadataImpl.EagerSnapshot eagerSnapshot)
      throws IOException, ConfigurationException {
    boolean reuse = eagerSnapshot != null && eagerSnapshot._reusable && eagerSnapshot._indexService == indexService
        && eagerSnapshot._propertiesLength == propertiesFingerprint._length
        && eagerSnapshot._propertiesCrc == propertiesFingerprint._crc
        && eagerSnapshot._indexMapLength == indexMapFingerprint._length
        && eagerSnapshot._indexMapCrc == indexMapFingerprint._crc;
    PropertiesConfiguration config = reuse ? eagerSnapshot._configuration
        : SegmentMetadataUtils.getPropertiesConfiguration(indexDir);
    SegmentMetadataImpl source = reuse ? eagerSnapshot._metadata : new SegmentMetadataImpl(indexDir, config);
    List<String> columns = new ArrayList<>(source.getColumnMetadataMap().keySet());
    columns.sort(Comparator.naturalOrder());
    if ((long) columns.size() * RECORD_SIZE + HEADER_SIZE > Integer.MAX_VALUE) {
      throw new IOException("Too many columns for mapped metadata: " + columns.size());
    }
    int blobBase = HEADER_SIZE + columns.size() * RECORD_SIZE;
    BlobWriter blobs = new BlobWriter(blobBase);
    BlobRef segmentConfig = blobs.add(encodeSegmentConfiguration(config));
    byte[] records = new byte[columns.size() * RECORD_SIZE];
    ByteBuffer recordBuffer = ByteBuffer.wrap(records).order(ByteOrder.BIG_ENDIAN);
    for (int ordinal = 0; ordinal < columns.size(); ordinal++) {
      String column = columns.get(ordinal);
      ColumnMetadata metadata = source.getColumnMetadataFor(column);
      int offset = ordinal * RECORD_SIZE;
      putRef(recordBuffer, offset + NAME, blobs.add(column));
      putRef(recordBuffer, offset + FIELD_SPEC, blobs.add(fieldSpecJson(metadata.getFieldSpec()).toString()));
      recordBuffer.putInt(offset + TOTAL_DOCS, metadata.getTotalDocs());
      recordBuffer.putInt(offset + CARDINALITY, metadata.getCardinality());
      int flags = (metadata.hasDictionary() ? HAS_DICTIONARY : 0) | (metadata.isSorted() ? SORTED : 0)
          | (metadata.isNonNull() ? NON_NULL : 0) | (metadata.isMinMaxValueInvalid() ? INVALID_MIN_MAX : 0)
          | (metadata.isAscii() ? ASCII : 0) | (metadata.isAutoGenerated() ? AUTO_GENERATED : 0);
      recordBuffer.putInt(offset + FLAGS, flags);
      EncodingType encoding = metadata.getForwardIndexEncoding();
      recordBuffer.putInt(offset + ENCODING, encoding == null ? 0 : encoding == EncodingType.RAW ? 1 : 2);
      recordBuffer.putInt(offset + SHORTEST, metadata.getLengthOfShortestElement());
      recordBuffer.putInt(offset + LONGEST, metadata.getLengthOfLongestElement());
      recordBuffer.putInt(offset + TOTAL_ENTRIES, metadata.getTotalNumberOfEntries());
      recordBuffer.putInt(offset + MAX_MV, metadata.getMaxNumberOfMultiValues());
      recordBuffer.putInt(offset + MAX_ROW, metadata.getMaxRowLengthInBytes());
      recordBuffer.putInt(offset + BITS, metadata.getBitsPerElement());
      writeValue(recordBuffer, offset + MIN_TAG, offset + MIN_RAW, offset + MIN_BLOB, metadata.getMinValue(), blobs);
      writeValue(recordBuffer, offset + MAX_TAG, offset + MAX_RAW, offset + MAX_BLOB, metadata.getMaxValue(), blobs);
      PartitionFunction partitionFunction = metadata.getPartitionFunction();
      putRef(recordBuffer, offset + PARTITION_FUNCTION,
          partitionFunction != null ? blobs.add(encodePartitionFunction(column, config)) : BlobRef.ABSENT);
      putRef(recordBuffer, offset + PARTITIONS,
          metadata.getPartitions() != null ? blobs.add(encodePartitions(metadata.getPartitions())) : BlobRef.ABSENT);
      if (metadata instanceof ColumnMetadataImpl) {
        ColumnMetadataImpl impl = (ColumnMetadataImpl) metadata;
        putRef(recordBuffer, offset + PARENT, blobs.add(impl.getParentColumn()));
        putRef(recordBuffer, offset + SPARSE_KEYS, blobs.addJson(impl.getSparseKeys()));
        putRef(recordBuffer, offset + SPARSE_MULTI_VALUE_KEYS, blobs.addJson(impl.getSparseMultiValueKeys()));
        putRef(recordBuffer, offset + SPARSE_KEY_TYPES, blobs.addJson(impl.getSparseKeyTypes()));
      } else {
        putRef(recordBuffer, offset + PARENT, BlobRef.ABSENT);
        putRef(recordBuffer, offset + SPARSE_KEYS, BlobRef.ABSENT);
        putRef(recordBuffer, offset + SPARSE_MULTI_VALUE_KEYS, BlobRef.ABSENT);
        putRef(recordBuffer, offset + SPARSE_KEY_TYPES, BlobRef.ABSENT);
      }
      recordBuffer.putLong(offset + RAW_UNCOMPRESSED_SIZE,
          metadata.getRawForwardIndexUncompressedValueSizeInBytes());
      recordBuffer.putLong(offset + DICTIONARY_UNCOMPRESSED_SIZE,
          metadata.getDictionaryEncodedUncompressedValueSizeInBytes());
      putRef(recordBuffer, offset + COMPRESSION_TYPE,
          blobs.add(metadata.getRawForwardIndexChunkCompressionType() != null
              ? metadata.getRawForwardIndexChunkCompressionType().name() : null));
      putRef(recordBuffer, offset + TRANSFORM_FUNCTION, blobs.add(metadata.getTransformFunction()));
      recordBuffer.putInt(offset + TRANSFORM_PROVENANCE_VERSION, metadata.getTransformFunctionProvenanceVersion());
      putRef(recordBuffer, offset + TRANSFORM_FINGERPRINT, blobs.add(metadata.getTransformFunctionFingerprint()));
      int numIndexes = metadata.getNumIndexes();
      recordBuffer.putInt(offset + INDEX_COUNT, numIndexes);
      if (numIndexes == 0) {
        putRef(recordBuffer, offset + INDEXES, BlobRef.ABSENT);
      } else {
        List<IndexSize> sizes = new ArrayList<>(numIndexes);
        for (int i = 0; i < numIndexes; i++) {
          sizes.add(new IndexSize(indexService.get(metadata.getIndexType(i)).getId(), metadata.getIndexSize(i)));
        }
        putRef(recordBuffer, offset + INDEXES, blobs.add(encodeIndexSizes(sizes)));
      }
    }
    byte[] blobBytes = blobs.toByteArray();
    long totalSize = (long) HEADER_SIZE + records.length + blobBytes.length;
    if (totalSize > Integer.MAX_VALUE) {
      throw new IOException("Mapped metadata exceeds 2 GiB: " + totalSize);
    }
    byte[] bytes = new byte[(int) totalSize];
    ByteBuffer header = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
    header.putInt(0, MAGIC);
    header.putInt(4, VERSION);
    header.putLong(8, totalSize);
    header.putLong(16, propertiesFingerprint._length);
    header.putInt(24, propertiesFingerprint._crc);
    header.putLong(28, indexMapFingerprint._length);
    header.putInt(36, indexMapFingerprint._crc);
    header.putInt(44, segmentConfig._offset);
    header.putInt(48, segmentConfig._length);
    header.putInt(52, columns.size());
    header.putInt(56, HEADER_SIZE);
    header.putInt(60, blobBase);
    System.arraycopy(records, 0, bytes, HEADER_SIZE, records.length);
    System.arraycopy(blobBytes, 0, bytes, blobBase, blobBytes.length);
    header.putInt(40, sidecarCrc(bytes));
    return bytes;
  }

  private static ObjectNode fieldSpecJson(FieldSpec fieldSpec) {
    ObjectNode json = fieldSpec.toJsonObject();
    JsonNode defaultNullValue = json.get("defaultNullValue");
    if (defaultNullValue != null && (defaultNullValue.isNumber() || fieldSpec.getDataType() == DataType.TIMESTAMP)) {
      json.put("defaultNullValue", fieldSpec.getDefaultNullValueString());
    }
    // TimeFieldSpec omits the discriminator, including when nested in a ComplexFieldSpec.
    json.put("fieldType", fieldSpec.getFieldType().toString());
    if (fieldSpec instanceof ComplexFieldSpec) {
      ObjectNode children = (ObjectNode) json.get("childFieldSpecs");
      for (Map.Entry<String, FieldSpec> entry : ((ComplexFieldSpec) fieldSpec).getChildFieldSpecs().entrySet()) {
        children.set(entry.getKey(), fieldSpecJson(entry.getValue()));
      }
    }
    return json;
  }

  private static byte[] encodeSegmentConfiguration(PropertiesConfiguration config)
      throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream output = new DataOutputStream(bytes)) {
      List<String> keys = CommonsConfigurationUtils.getKeys(config).stream()
          .filter(key -> !key.startsWith(V1Constants.MetadataKeys.Column.COLUMN_PROPS_KEY_PREFIX))
          .sorted().collect(Collectors.toList());
      output.writeInt(keys.size());
      for (String key : keys) {
        writeString(output, key);
        Object value = config.getProperty(key);
        if (value instanceof List<?>) {
          List<?> values = (List<?>) value;
          output.writeInt(values.size());
          for (Object entry : values) {
            writeString(output, String.valueOf(entry));
          }
        } else {
          output.writeInt(1);
          writeString(output, String.valueOf(value));
        }
      }
    }
    return bytes.toByteArray();
  }

  private static byte[] encodePartitionFunction(String column, PropertiesConfiguration metadata)
      throws IOException {
    String prefix = V1Constants.MetadataKeys.Column.COLUMN_PROPS_KEY_PREFIX + column + ".";
    String name = metadata.getString(prefix + V1Constants.MetadataKeys.Column.PARTITION_FUNCTION);
    int numPartitions = metadata.getInt(prefix + V1Constants.MetadataKeys.Column.NUM_PARTITIONS);
    Configuration functionConfig = metadata.subset(prefix + V1Constants.MetadataKeys.Column.PARTITION_FUNCTION_CONFIG);
    Map<String, String> config = new HashMap<>();
    functionConfig.forEach((key, value) -> config.put(key,
        value instanceof List ? ((List<?>) value).stream().map(String::valueOf).collect(Collectors.joining(","))
            : value.toString()));
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream output = new DataOutputStream(bytes)) {
      writeString(output, name);
      output.writeInt(numPartitions);
      output.writeInt(config.size());
      for (String key : config.keySet().stream().sorted().collect(Collectors.toList())) {
        writeString(output, key);
        writeString(output, config.get(key));
      }
    }
    return bytes.toByteArray();
  }

  private static byte[] encodePartitions(Set<Integer> partitions)
      throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream output = new DataOutputStream(bytes)) {
      output.writeInt(partitions.size());
      for (int partition : partitions.stream().sorted().collect(Collectors.toList())) {
        output.writeInt(partition);
      }
    }
    return bytes.toByteArray();
  }

  private static byte[] encodeIndexSizes(List<IndexSize> sizes)
      throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream output = new DataOutputStream(bytes)) {
      for (IndexSize size : sizes) {
        writeString(output, size._type);
        output.writeLong(size._size);
      }
    }
    return bytes.toByteArray();
  }

  @Nullable
  private static File findIndexMap(File indexDir) {
    File v3 = new File(new File(indexDir, "v3"), V1Constants.INDEX_MAP_FILE_NAME);
    return v3.isFile() ? v3 : null;
  }

  private static Fingerprint indexMapFingerprint(File indexDir, IndexService indexService)
      throws IOException {
    File indexMap = findIndexMap(indexDir);
    return indexMapFingerprint(indexMap != null ? Files.readAllBytes(indexMap.toPath()) : null, indexService);
  }

  private static Fingerprint indexMapFingerprint(@Nullable byte[] indexMapBytes, IndexService indexService)
      throws IOException {
    Fingerprint file = Fingerprint.of(indexMapBytes);
    // A newly registered index can turn a previously unknown index_map entry into an available size.
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (DataOutputStream output = new DataOutputStream(bytes)) {
      output.writeInt(file._crc);
      for (IndexType<?, ?, ?> type : indexService.getAllIndexes()) {
        writeString(output, type.getId());
      }
    }
    byte[] encoded = bytes.toByteArray();
    return new Fingerprint(file._length, crc(encoded, 0, encoded.length));
  }

  private static void writeValue(ByteBuffer target, int tagOffset, int rawOffset, int blobOffset,
      @Nullable Comparable<?> value, BlobWriter blobs) {
    int tag = NO_VALUE;
    long raw = 0;
    BlobRef blob = BlobRef.ABSENT;
    if (value instanceof Integer) {
      tag = INT_VALUE;
      raw = (Integer) value;
    } else if (value instanceof Long) {
      tag = LONG_VALUE;
      raw = (Long) value;
    } else if (value instanceof Float) {
      tag = FLOAT_VALUE;
      raw = Float.floatToRawIntBits((Float) value);
    } else if (value instanceof Double) {
      tag = DOUBLE_VALUE;
      raw = Double.doubleToRawLongBits((Double) value);
    } else if (value instanceof BigDecimal) {
      tag = DECIMAL_VALUE;
      blob = blobs.add(value.toString());
    } else if (value instanceof String) {
      tag = STRING_VALUE;
      blob = blobs.add((String) value);
    } else if (value instanceof ByteArray) {
      tag = BYTES_VALUE;
      blob = blobs.add(((ByteArray) value).getBytes());
    } else if (value != null) {
      throw new IllegalArgumentException("Unsupported metadata value: " + value.getClass());
    }
    target.putInt(tagOffset, tag);
    target.putLong(rawOffset, raw);
    putRef(target, blobOffset, blob);
  }

  private static void putRef(ByteBuffer target, int offset, BlobRef ref) {
    target.putInt(offset, ref._offset);
    target.putInt(offset + 4, ref._length);
  }

  @Nullable
  private static byte[] readValid(File file, Fingerprint properties, Fingerprint indexMap)
      throws IOException {
    if (!file.isFile() || file.length() < HEADER_SIZE || file.length() > Integer.MAX_VALUE) {
      return null;
    }
    byte[] bytes = Files.readAllBytes(file.toPath());
    try {
      validate(bytes, properties, indexMap);
      return bytes;
    } catch (RuntimeException e) {
      return null;
    }
  }

  private static void validate(byte[] bytes, Fingerprint properties, Fingerprint indexMap) {
    ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.BIG_ENDIAN);
    if (buffer.getInt(0) != MAGIC || buffer.getInt(4) != VERSION || buffer.getLong(8) != bytes.length
        || buffer.getLong(16) != properties._length || buffer.getInt(24) != properties._crc
        || buffer.getLong(28) != indexMap._length || buffer.getInt(36) != indexMap._crc
        || buffer.getInt(40) != sidecarCrc(bytes)) {
      throw new IllegalArgumentException("Invalid metadata header");
    }
    int count = buffer.getInt(52);
    int table = buffer.getInt(56);
    int blobStart = buffer.getInt(60);
    if (count < 0 || table != HEADER_SIZE || (long) table + (long) count * RECORD_SIZE != blobStart
        || blobStart > bytes.length) {
      throw new IllegalArgumentException("Invalid column table bounds");
    }
    validateBlob(buffer, buffer.getInt(44), buffer.getInt(48), blobStart, bytes.length, false);
    validateSegmentConfiguration(bytes, buffer.getInt(44), buffer.getInt(48));
    String prior = null;
    for (int i = 0; i < count; i++) {
      int record = table + i * RECORD_SIZE;
      for (int field : new int[]{NAME, FIELD_SPEC, MIN_BLOB, MAX_BLOB, PARTITION_FUNCTION, PARTITIONS, PARENT,
          SPARSE_KEYS, SPARSE_MULTI_VALUE_KEYS, SPARSE_KEY_TYPES, COMPRESSION_TYPE, INDEXES, TRANSFORM_FUNCTION,
          TRANSFORM_FINGERPRINT}) {
        validateBlob(buffer, buffer.getInt(record + field), buffer.getInt(record + field + 4), blobStart,
            bytes.length, field != NAME && field != FIELD_SPEC);
      }
      int nameOffset = buffer.getInt(record + NAME);
      int nameLength = buffer.getInt(record + NAME + 4);
      String name = readString(bytes, nameOffset, nameLength);
      if (prior != null && prior.compareTo(name) >= 0) {
        throw new IllegalArgumentException("Column names are not sorted and unique");
      }
      prior = name;
      int minTag = buffer.getInt(record + MIN_TAG);
      int maxTag = buffer.getInt(record + MAX_TAG);
      int encoding = buffer.getInt(record + ENCODING);
      if (minTag < NO_VALUE || minTag > BYTES_VALUE || maxTag < NO_VALUE || maxTag > BYTES_VALUE
          || encoding < 0 || encoding > 2 || buffer.getInt(record + INDEX_COUNT) < 0) {
        throw new IllegalArgumentException("Invalid column value tag or index count");
      }
      validateValueBlob(buffer, record + MIN_BLOB, minTag);
      validateValueBlob(buffer, record + MAX_BLOB, maxTag);
      validateIndexSizes(bytes, buffer.getInt(record + INDEXES), buffer.getInt(record + INDEXES + 4),
          buffer.getInt(record + INDEX_COUNT));
    }
  }

  private static void validateValueBlob(ByteBuffer buffer, int field, int tag) {
    boolean usesBlob = tag == DECIMAL_VALUE || tag == STRING_VALUE || tag == BYTES_VALUE;
    int offset = buffer.getInt(field);
    int length = buffer.getInt(field + 4);
    if (usesBlob ? offset < 0 : offset != -1 || length != 0) {
      throw new IllegalArgumentException("Invalid typed value blob");
    }
  }

  private static void validateSegmentConfiguration(byte[] bytes, int offset, int length) {
    try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes, offset, length))) {
      int count = input.readInt();
      if (count < 0 || count > length / 8) {
        throw new IllegalArgumentException("Invalid segment property count");
      }
      for (int i = 0; i < count; i++) {
        readString(input);
        int valueCount = input.readInt();
        if (valueCount < 0 || valueCount > input.available() / 4) {
          throw new IllegalArgumentException("Invalid segment property value count");
        }
        for (int j = 0; j < valueCount; j++) {
          readString(input);
        }
      }
      if (input.available() != 0) {
        throw new IllegalArgumentException("Trailing segment property bytes");
      }
    } catch (IOException e) {
      throw new IllegalArgumentException("Invalid segment properties", e);
    }
  }

  private static void validateBlob(ByteBuffer buffer, int offset, int length, int blobStart, int total,
      boolean optional) {
    if (optional && offset == -1 && length == 0) {
      return;
    }
    if (offset < blobStart || length < 0 || (long) offset + length > total) {
      throw new IllegalArgumentException("Invalid metadata blob bounds");
    }
  }

  private static void validateIndexSizes(byte[] bytes, int offset, int length, int count) {
    if (count == 0) {
      if (offset != -1 || length != 0) {
        throw new IllegalArgumentException("Invalid empty index-size list");
      }
      return;
    }
    ByteBuffer buffer = ByteBuffer.wrap(bytes, offset, length).order(ByteOrder.BIG_ENDIAN);
    int cursor = offset;
    int end = offset + length;
    for (int i = 0; i < count; i++) {
      if (cursor + 4 > end) {
        throw new IllegalArgumentException("Truncated index-size name");
      }
      int nameLength = buffer.getInt(cursor);
      cursor += 4;
      if (nameLength < 0 || (long) cursor + nameLength + 8 > end) {
        throw new IllegalArgumentException("Invalid index-size entry");
      }
      String type = new String(bytes, cursor, nameLength, StandardCharsets.UTF_8);
      if (IndexService.getInstance().get(type) == null) {
        throw new IllegalArgumentException("Unknown index type: " + type);
      }
      cursor += nameLength + 8;
    }
    if (cursor != end) {
      throw new IllegalArgumentException("Trailing index-size bytes");
    }
  }

  static String readString(DataInputStream input)
      throws IOException {
    int length = input.readInt();
    if (length < 0 || length > input.available()) {
      throw new IOException("Invalid string length: " + length);
    }
    byte[] bytes = new byte[length];
    input.readFully(bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static String readString(byte[] bytes, int offset, int length) {
    return new String(bytes, offset, length, StandardCharsets.UTF_8);
  }

  private static void writeString(DataOutputStream output, String string)
      throws IOException {
    byte[] bytes = string.getBytes(StandardCharsets.UTF_8);
    output.writeInt(bytes.length);
    output.write(bytes);
  }

  private static int crc(byte[] bytes, int offset, int length) {
    CRC32C crc = new CRC32C();
    crc.update(bytes, offset, length);
    return (int) crc.getValue();
  }

  private static int sidecarCrc(byte[] bytes) {
    CRC32C crc = new CRC32C();
    crc.update(bytes, 0, 40);
    for (int i = 0; i < Integer.BYTES; i++) {
      crc.update(0);
    }
    crc.update(bytes, 44, bytes.length - 44);
    return (int) crc.getValue();
  }

  private static void writeAtomically(File sidecar, byte[] bytes)
      throws IOException {
    Path path = sidecar.toPath();
    Path temp = Files.createTempFile(path.getParent(), TEMP_FILE_PREFIX, TEMP_FILE_SUFFIX);
    try {
      Files.write(temp, bytes);
      try {
        Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      } catch (AtomicMoveNotSupportedException e) {
        Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING);
      }
    } finally {
      Files.deleteIfExists(temp);
    }
  }

  /// Shares an identical column directory across segments while each segment retains its own mapped statistics.
  /// Field specs are mutable, so identity keeps the interner hash stable even if a caller changes a shared spec.
  private static final class ColumnLayout {
    private final String[] _names;
    private final FieldSpec[] _fieldSpecs;
    private final int _hashCode;

    private ColumnLayout(String[] names, FieldSpec[] fieldSpecs) {
      _names = names;
      _fieldSpecs = fieldSpecs;
      int hashCode = names.length;
      for (int i = 0; i < names.length; i++) {
        hashCode = 31 * (31 * hashCode + System.identityHashCode(names[i]))
            + System.identityHashCode(fieldSpecs[i]);
      }
      _hashCode = hashCode;
    }

    @Override
    public int hashCode() {
      return _hashCode;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof ColumnLayout)) {
        return false;
      }
      ColumnLayout that = (ColumnLayout) other;
      if (_hashCode != that._hashCode || _names.length != that._names.length) {
        return false;
      }
      for (int i = 0; i < _names.length; i++) {
        if (_names[i] != that._names[i] || _fieldSpecs[i] != that._fieldSpecs[i]) {
          return false;
        }
      }
      return true;
    }
  }

  private static final class Fingerprint {
    private final long _length;
    private final int _crc;

    private Fingerprint(long length, int crc) {
      _length = length;
      _crc = crc;
    }

    private boolean sameAs(Fingerprint other) {
      return _length == other._length && _crc == other._crc;
    }

    static Fingerprint of(@Nullable File file)
        throws IOException {
      if (file == null || !file.isFile()) {
        return new Fingerprint(-1, 0);
      }
      return of(Files.readAllBytes(file.toPath()));
    }

    static Fingerprint of(@Nullable byte[] bytes) {
      return bytes == null ? new Fingerprint(-1, 0) : new Fingerprint(bytes.length, crc(bytes, 0, bytes.length));
    }
  }

  private static final class IndexSize {
    private final String _type;
    private final long _size;

    private IndexSize(String type, long size) {
      _type = type;
      _size = size;
    }
  }

  private static final class BlobRef {
    private static final BlobRef ABSENT = new BlobRef(-1, 0);
    private final int _offset;
    private final int _length;

    private BlobRef(int offset, int length) {
      _offset = offset;
      _length = length;
    }
  }

  private static final class BlobWriter {
    private final int _base;
    private final ByteArrayOutputStream _bytes = new ByteArrayOutputStream();

    private BlobWriter(int base) {
      _base = base;
    }

    private BlobRef add(@Nullable String value) {
      return value != null ? add(value.getBytes(StandardCharsets.UTF_8)) : BlobRef.ABSENT;
    }

    private BlobRef addJson(@Nullable Object value)
        throws IOException {
      return value != null ? add(JsonUtils.objectToString(value)) : BlobRef.ABSENT;
    }

    private BlobRef add(byte[] value) {
      int offset = _base + _bytes.size();
      _bytes.writeBytes(value);
      return new BlobRef(offset, value.length);
    }

    private byte[] toByteArray() {
      return _bytes.toByteArray();
    }
  }
}
