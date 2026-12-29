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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.impl.UnionListWriter;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.spi.ColumnMetadata;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.segment.spi.V1Constants;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.store.SegmentDirectoryPaths;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.UpsertConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.data.DimensionFieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.TimeUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;


/// End-to-end tests that build a Pinot segment from the same Arrow data via row-major and
/// column-major paths and assert the produced segments carry equivalent metadata.
///
/// Paths exercised:
///
/// - Row-major: [ArrowRecordReader] → `new SegmentIndexCreationDriver(config, recordReader)` →
///      `driver.build()`
/// - Column-major (file): [ArrowFileColumnReaderFactory] →
///      `new SegmentIndexCreationDriver(config, columnReaderFactory)` → `driver.build()` →
///      `buildColumnar()`
/// - Column-major (in-memory, disk-free): [ArrowColumnReaderFactory] over an
///      [ArrowStreamReader] backed by a [ByteArrayInputStream] → same driver path.
///      Proves the disk-free path produces the same segment metadata as the file path.
///
/// The test asserts identical per-column cardinality, min, max, totalDocs, data type, and
/// segment-level doc count across each compared pair.
public class ArrowColumnarBuildIntegrationTest {

  private static final String TABLE_NAME = "arrowColumnarBuildTest";
  private static final TableConfig TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();
  private static final int ROW_COUNT = 64;
  private static final int VALUE_TRANSFORM_ROW_COUNT = 8;

  private Path _tempDir;

  @BeforeMethod
  public void setUp()
      throws IOException {
    _tempDir = Files.createTempDirectory("arrow-columnar-integration");
  }

  @AfterMethod
  public void tearDown()
      throws IOException {
    if (_tempDir != null) {
      try (var stream = Files.walk(_tempDir)) {
        stream.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
          try {
            Files.deleteIfExists(p);
          } catch (IOException ignored) {
            // best effort
          }
        });
      }
    }
  }

  @Test
  public void testSegmentMetadataEquivalenceRowMajorVsFileColumnar()
      throws Exception {
    File arrowFile = writeArrowFileFixture("equivalence-file.arrow");
    org.apache.pinot.spi.data.Schema schema = fixturePinotSchema();

    File rowMajorSegmentDir = buildSegment(arrowFile, "rowMajor", schema, TABLE_CONFIG, false);
    File columnarSegmentDir = buildSegment(arrowFile, "fileColumnar", schema, TABLE_CONFIG, true);

    assertSegmentMetadataEquivalence(rowMajorSegmentDir, columnarSegmentDir);
  }

  @Test
  public void testSegmentMetadataEquivalenceRowMajorVsInMemoryColumnar()
      throws Exception {
    // Same data is materialised two ways. The row-major path needs a file because
    // ArrowRecordReader.init only accepts File; the in-memory column-major path consumes the
    // same data as Arrow IPC stream bytes via ArrowStreamReader — no file touched on that path.
    File arrowFile = writeArrowFileFixture("equivalence-inmem-source.arrow");
    byte[] streamBytes = writeArrowStreamBytes();

    File rowMajorSegmentDir = buildSegment(arrowFile, "rowMajor", fixturePinotSchema(), TABLE_CONFIG, false);
    File columnarSegmentDir = buildSegmentInMemoryColumnar(streamBytes, "inMemColumnar");

    assertSegmentMetadataEquivalence(rowMajorSegmentDir, columnarSegmentDir);
  }

  /// BOOLEAN and TIMESTAMP columns exercise the column-major type-normalization path: the Arrow source
  /// surfaces `Boolean` / `Timestamp` (or `LocalDateTime`) values that must be coerced
  /// to the stored `INT` / `LONG` to match what the row-major `DataTypeTransformer`
  /// produces. Before normalization the column-major build crashed on these types (the typed stats
  /// collectors / index creators cast-failed on the source Java type). Asserts both per-column metadata
  /// and per-docId record values match the row-major segment built from the same file.
  @Test
  public void testTypeNormalizationRowMajorVsColumnar()
      throws Exception {
    File arrowFile = writeTypedArrowFileFixture("typed-equivalence.arrow");
    org.apache.pinot.spi.data.Schema schema = typedPinotSchema();

    File rowMajorSeg = buildSegment(arrowFile, "rmTyped", schema, TABLE_CONFIG, false);
    File columnarSeg = buildSegment(arrowFile, "colTyped", schema, TABLE_CONFIG, true);

    assertSegmentMetadataEquivalence(rowMajorSeg, columnarSeg);
    assertPerDocRecordEquivalence(rowMajorSeg, columnarSeg, new String[]{"intCol", "boolCol", "tsCol", "stringCol"});
  }

  private void assertPerDocRecordEquivalence(File segDirA, File segDirB, String[] columns)
      throws Exception {
    IndexSegment segA = ImmutableSegmentLoader.load(segDirA, ReadMode.heap);
    IndexSegment segB = ImmutableSegmentLoader.load(segDirB, ReadMode.heap);
    try {
      int numDocs = segA.getSegmentMetadata().getTotalDocs();
      assertEquals(segB.getSegmentMetadata().getTotalDocs(), numDocs, "doc count mismatch");
      GenericRow rowA = new GenericRow();
      GenericRow rowB = new GenericRow();
      for (int docId = 0; docId < numDocs; docId++) {
        rowA.clear();
        rowB.clear();
        segA.getRecord(docId, rowA);
        segB.getRecord(docId, rowB);
        for (String column : columns) {
          Object expected = rowA.getValue(column);
          Object actual = rowB.getValue(column);
          String message = "value mismatch on column " + column + " at docId " + docId;
          if (expected instanceof Object[] && actual instanceof Object[]) {
            // Multi-value columns surface as Object[]; compare element-wise.
            assertEquals((Object[]) actual, (Object[]) expected, message);
          } else {
            assertEquals(actual, expected, message);
          }
          assertEquals(rowB.isNullValue(column), rowA.isNullValue(column),
              "null mismatch on column " + column + " at docId " + docId);
        }
      }
    } finally {
      segA.destroy();
      segB.destroy();
    }
  }

  private org.apache.pinot.spi.data.Schema typedPinotSchema() {
    org.apache.pinot.spi.data.Schema schema = new org.apache.pinot.spi.data.Schema();
    schema.setSchemaName(TABLE_NAME);
    schema.addField(new DimensionFieldSpec("intCol", DataType.INT, true));
    schema.addField(new DimensionFieldSpec("boolCol", DataType.BOOLEAN, true));
    schema.addField(new DimensionFieldSpec("tsCol", DataType.TIMESTAMP, true));
    schema.addField(new DimensionFieldSpec("stringCol", DataType.STRING, true));
    return schema;
  }

  private File writeTypedArrowFileFixture(String fileName)
      throws IOException {
    Field intField = new Field("intCol", FieldType.nullable(new ArrowType.Int(32, true)), null);
    Field boolField = new Field("boolCol", FieldType.nullable(new ArrowType.Bool()), null);
    Field tsField =
        new Field("tsCol", FieldType.nullable(new ArrowType.Timestamp(TimeUnit.MILLISECOND, null)), null);
    Field stringField = new Field("stringCol", FieldType.nullable(new ArrowType.Utf8()), null);
    Schema arrowSchema = new Schema(Arrays.asList(intField, boolField, tsField, stringField));

    File out = _tempDir.resolve(fileName).toFile();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator);
        FileOutputStream fos = new FileOutputStream(out);
        FileChannel channel = fos.getChannel();
        ArrowFileWriter writer = new ArrowFileWriter(root, null, channel)) {
      IntVector intVec = (IntVector) root.getVector("intCol");
      BitVector boolVec = (BitVector) root.getVector("boolCol");
      TimeStampMilliVector tsVec = (TimeStampMilliVector) root.getVector("tsCol");
      VarCharVector stringVec = (VarCharVector) root.getVector("stringCol");

      intVec.allocateNew(ROW_COUNT);
      boolVec.allocateNew(ROW_COUNT);
      tsVec.allocateNew(ROW_COUNT);
      stringVec.allocateNew(ROW_COUNT * 8, ROW_COUNT);

      for (int i = 0; i < ROW_COUNT; i++) {
        intVec.set(i, i);
        boolVec.set(i, i % 2);                     // alternating false/true -> stored INT 0/1
        tsVec.set(i, 1_700_000_000_000L + i);      // epoch millis
        stringVec.set(i, ("row_" + i).getBytes(StandardCharsets.UTF_8));
      }
      intVec.setValueCount(ROW_COUNT);
      boolVec.setValueCount(ROW_COUNT);
      tsVec.setValueCount(ROW_COUNT);
      stringVec.setValueCount(ROW_COUNT);
      root.setRowCount(ROW_COUNT);

      writer.start();
      writer.writeBatch();
      writer.end();
    }
    return out;
  }

  /// Type-mismatch fallback: the Arrow source stores `intCol` as a 64-bit integer (INT64) while the Pinot
  /// schema declares it `INT` (32-bit). On the column-major build the typed fast path must decline this
  /// column (`ColumnReader.isInt()` is false for a 64-bit reader) WITHOUT advancing the reader, so the shared
  /// Object path re-reads it from the start and coerces INT64 -&gt; INT exactly as the row-major
  /// `DataTypeTransformer` does. This exercises the `indexSingleValuePrimitive` per-case guard
  /// (`if (!columnReader.isInt()) return false;`), which is otherwise unexercised because every other
  /// column-major test pairs a numeric column with a matching-width source. `longCol` (INT64 -&gt; LONG) is a
  /// matching-width control that stays on the fast path. Asserts per-doc equivalence with the row-major segment
  /// built from the same file.
  @Test
  public void testSourceSchemaTypeMismatchInt64ToIntEquivalence()
      throws Exception {
    File arrowFile = writeInt64SourceArrowFileFixture("type-mismatch-int64.arrow");
    org.apache.pinot.spi.data.Schema schema = int64SourceIntSchema();

    File rowMajorSeg = buildSegment(arrowFile, "rmMismatch", schema, TABLE_CONFIG, false);
    File columnarSeg = buildSegment(arrowFile, "colMismatch", schema, TABLE_CONFIG, true);

    assertSegmentMetadataEquivalence(rowMajorSeg, columnarSeg);
    assertPerDocRecordEquivalence(rowMajorSeg, columnarSeg, new String[]{"intCol", "longCol"});
  }

  private org.apache.pinot.spi.data.Schema int64SourceIntSchema() {
    org.apache.pinot.spi.data.Schema schema = new org.apache.pinot.spi.data.Schema();
    schema.setSchemaName(TABLE_NAME);
    // intCol is stored as INT64 in Arrow but declared INT here, forcing the typed fast path to decline and fall
    // back to the coercing Object path. longCol stays INT64 -> LONG as a matching-width control column.
    schema.addField(new DimensionFieldSpec("intCol", DataType.INT, true));
    schema.addField(new DimensionFieldSpec("longCol", DataType.LONG, true));
    return schema;
  }

  private File writeInt64SourceArrowFileFixture(String fileName)
      throws IOException {
    Field intField = new Field("intCol", FieldType.nullable(new ArrowType.Int(64, true)), null);
    Field longField = new Field("longCol", FieldType.nullable(new ArrowType.Int(64, true)), null);
    Schema arrowSchema = new Schema(Arrays.asList(intField, longField));

    File out = _tempDir.resolve(fileName).toFile();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator);
        FileOutputStream fos = new FileOutputStream(out);
        FileChannel channel = fos.getChannel();
        ArrowFileWriter writer = new ArrowFileWriter(root, null, channel)) {
      BigIntVector intVec = (BigIntVector) root.getVector("intCol");
      BigIntVector longVec = (BigIntVector) root.getVector("longCol");

      intVec.allocateNew(ROW_COUNT);
      longVec.allocateNew(ROW_COUNT);

      for (int i = 0; i < ROW_COUNT; i++) {
        intVec.set(i, i); // small values that fit in INT after INT64 -> INT coercion
        longVec.set(i, 1_000_000_000_000L + i);
      }
      intVec.setValueCount(ROW_COUNT);
      longVec.setValueCount(ROW_COUNT);
      root.setRowCount(ROW_COUNT);

      writer.start();
      writer.writeBatch();
      writer.end();
    }
    return out;
  }

  /// Guardrail for any change that processes the Arrow source one record batch at a time: a segment
  /// built from a multi-batch file must have byte-identical indexes and be per-docId equal to
  /// one built from a single-batch file carrying the same logical rows, and the naturally-ascending
  /// column must stay sorted across the batch boundary. A batch-boundary ordering bug would change
  /// `isSorted`, the inverted index on `category`, or the per-doc values. Also cross-checks
  /// the multi-batch columnar segment against the row-major segment from the same file.
  @Test
  public void testMultiBatchColumnarEquivalence()
      throws Exception {
    String[] columns = {"id", "category", "label"};
    File singleBatchFile = writeGuardrailArrowFile("guardrail-single.arrow", 1, 60);
    File multiBatchFile = writeGuardrailArrowFile("guardrail-multi.arrow", 3, 20);

    File singleColSeg = buildGuardrailSegment(singleBatchFile, "guardSingleCol", true);
    File multiColSeg = buildGuardrailSegment(multiBatchFile, "guardMultiCol", true);
    File multiRowSeg = buildGuardrailSegment(multiBatchFile, "guardMultiRow", false);

    // Same logical data, different batching -> byte-identical indexes and per-doc values.
    assertIndexPayloadEquivalence(singleColSeg, multiColSeg);
    assertPerDocRecordEquivalence(singleColSeg, multiColSeg, columns);
    // Cross-path: multi-batch columnar == row-major.
    assertPerDocRecordEquivalence(multiRowSeg, multiColSeg, columns);

    // The ascending column stays sorted across the batch boundary.
    IndexSegment seg = ImmutableSegmentLoader.load(multiColSeg, ReadMode.heap);
    try {
      assertTrue(seg.getSegmentMetadata().getColumnMetadataFor("id").isSorted(),
          "id must be detected as sorted across batches");
    } finally {
      seg.destroy();
    }
  }

  private File buildGuardrailSegment(File arrowFile, String segmentName, boolean columnar)
      throws Exception {
    org.apache.pinot.spi.data.Schema schema = new org.apache.pinot.spi.data.Schema();
    schema.setSchemaName(TABLE_NAME);
    schema.addField(new DimensionFieldSpec("id", DataType.INT, true));
    schema.addField(new DimensionFieldSpec("category", DataType.INT, true));
    schema.addField(new DimensionFieldSpec("label", DataType.STRING, true));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setInvertedIndexColumns(List.of("category"))
        .setCreateInvertedIndexDuringSegmentGeneration(true)
        .build();
    return buildSegment(arrowFile, segmentName, schema, tableConfig, columnar);
  }

  private File writeGuardrailArrowFile(String fileName, int batchCount, int rowsPerBatch)
      throws IOException {
    Field idField = new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null);
    Field catField = new Field("category", FieldType.nullable(new ArrowType.Int(32, true)), null);
    Field labelField = new Field("label", FieldType.nullable(new ArrowType.Utf8()), null);
    Schema arrowSchema = new Schema(Arrays.asList(idField, catField, labelField));

    File out = _tempDir.resolve(fileName).toFile();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator);
        FileOutputStream fos = new FileOutputStream(out);
        FileChannel channel = fos.getChannel();
        ArrowFileWriter writer = new ArrowFileWriter(root, null, channel)) {
      IntVector idVec = (IntVector) root.getVector("id");
      IntVector catVec = (IntVector) root.getVector("category");
      VarCharVector labelVec = (VarCharVector) root.getVector("label");

      writer.start();
      int globalRow = 0;
      for (int batch = 0; batch < batchCount; batch++) {
        root.allocateNew();
        idVec.allocateNew(rowsPerBatch);
        catVec.allocateNew(rowsPerBatch);
        labelVec.allocateNew(rowsPerBatch * 10L, rowsPerBatch);
        for (int row = 0; row < rowsPerBatch; row++) {
          idVec.set(row, globalRow);             // globally ascending -> sorted across batches
          catVec.set(row, globalRow % 4);        // low cardinality -> inverted index
          labelVec.set(row, ("row_" + globalRow).getBytes(StandardCharsets.UTF_8));
          globalRow++;
        }
        idVec.setValueCount(rowsPerBatch);
        catVec.setValueCount(rowsPerBatch);
        labelVec.setValueCount(rowsPerBatch);
        root.setRowCount(rowsPerBatch);
        writer.writeBatch();
      }
      writer.end();
    }
    return out;
  }

  /// The richest end-to-end equivalence: a multi-batch Arrow file combining a dictionary-encoded
  /// string, a nullable int with nulls crossing batch boundaries, a BOOLEAN, and a TIMESTAMP, built
  /// both row-major and column-major. Exercises together and across batch boundaries: the
  /// batch-bounded reader's per-batch dictionary decode, the null-value vector + default substitution,
  /// and Boolean/Timestamp stored-type coercion. Asserts per-docId record equality, metadata, and that
  /// the ascending id stays sorted across batches.
  @Test
  public void testRichMultiBatchEquivalence()
      throws Exception {
    File arrowFile = writeRichMultiBatchArrowFile("rich-multi.arrow", 7, 0, 12, 11);
    String[] columns = {"id", "color", "score", "flag", "ts"};

    org.apache.pinot.spi.data.Schema schema = new org.apache.pinot.spi.data.Schema();
    schema.setSchemaName(TABLE_NAME);
    schema.addField(new DimensionFieldSpec("id", DataType.INT, true));
    schema.addField(new DimensionFieldSpec("color", DataType.STRING, true));
    schema.addField(new DimensionFieldSpec("score", DataType.INT, true));
    schema.addField(new DimensionFieldSpec("flag", DataType.BOOLEAN, true));
    schema.addField(new DimensionFieldSpec("ts", DataType.TIMESTAMP, true));
    TableConfig tableConfig = new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME)
        .setNullHandlingEnabled(true).setInvertedIndexColumns(List.of("color")).build();

    File rowMajorSeg = buildSegment(arrowFile, "richRow", schema, tableConfig, false);
    SegmentGeneratorConfig config = newSegmentConfig("richCol", schema, tableConfig);
    SegmentIndexCreationDriver driver;
    long initBytes;
    long bytesPerPass;
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        FileChannel channel = FileChannel.open(arrowFile.toPath());
        ArrowFileReader reader = new ArrowFileReader(channel, allocator)) {
      bytesPerPass = reader.getRecordBlocks().stream()
          .mapToLong(block -> block.getMetadataLength() + block.getBodyLength()).sum();
      initBytes = reader.bytesRead(); // footer and dictionary, no record batches
    }
    try (ArrowFileColumnReaderFactory factory =
        new ArrowFileColumnReaderFactory(arrowFile, schema.getPhysicalColumnNames())) {
      driver = new SegmentIndexCreationDriver(config, factory);
      assertEquals(factory.bytesRead(), initBytes, "Initialization must not scan record batches");
      driver.build();
      assertEquals(factory.bytesRead(), initBytes + 2 * bytesPerPass,
          "Stats and indexing must each load every record batch just once");
    }
    File columnarSeg = driver.getOutputDirectory();

    assertIndexPayloadEquivalence(rowMajorSeg, columnarSeg);
    assertSegmentMetadataEquivalence(rowMajorSeg, columnarSeg);
    assertPerDocRecordEquivalence(rowMajorSeg, columnarSeg, columns);

    IndexSegment seg = ImmutableSegmentLoader.load(columnarSeg, ReadMode.heap);
    try {
      assertTrue(seg.getSegmentMetadata().getColumnMetadataFor("id").isSorted(),
          "id must be sorted across batches");
      int numDocs = seg.getSegmentMetadata().getTotalDocs();
      assertEquals(seg.getDataSource("score").getNullValueVector().getNullBitmap(numDocs).toArray(),
          new int[]{0, 5, 10, 15, 20, 25});
      assertEquals(seg.getDataSource("flag").getNullValueVector().getNullBitmap(numDocs).toArray(), new int[]{7, 19});
      DataSource color = seg.getDataSource("color");
      assertEquals(color.getInvertedIndex().getDocIds(color.getDictionary().indexOf("green"), numDocs),
          MutableRoaringBitmap.bitmapOf(1, 4, 7, 10, 13, 16, 19, 22, 25, 28));
    } finally {
      seg.destroy();
    }
  }

  @Test
  public void testFileFactorySubclassUsesItsWholeColumnReaders()
      throws Exception {
    File file = writeGuardrailArrowFile("custom-readers.arrow", 2, 3);
    var schema = new org.apache.pinot.spi.data.Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
        .addSingleValueDimension("id", DataType.INT).addSingleValueDimension("category", DataType.INT).build();
    SegmentGeneratorConfig config = newSegmentConfig("customReaders", schema, TABLE_CONFIG);

    SegmentIndexCreationDriver driver;
    try (ArrowFileColumnReaderFactory factory =
        new ArrowFileColumnReaderFactory(file, schema.getPhysicalColumnNames()) {
          @Override
          public ColumnReader getColumnReader(String columnName) {
            // Serves the ids for the category column too
            return super.getColumnReader("id");
          }
        }) {
      driver = new SegmentIndexCreationDriver(config, factory);
      driver.build();
    }

    IndexSegment segment = ImmutableSegmentLoader.load(driver.getOutputDirectory(), ReadMode.heap);
    try {
      ColumnMetadata category = segment.getSegmentMetadata().getColumnMetadataFor("category");
      assertEquals(category.getMinValue(), 0);
      assertEquals(category.getMaxValue(), 5);
      assertEquals(segment.getSegmentMetadata().getTotalDocs(), 6);
      for (int docId = 0; docId < 6; docId++) {
        GenericRow row = segment.getRecord(docId, new GenericRow());
        assertEquals(row.getValue("id"), docId);
        assertEquals(row.getValue("category"), docId);
      }
    } finally {
      segment.destroy();
    }
  }

  @Test
  public void testRandomAccessAfterDictionaryBatchScan()
      throws IOException {
    File file = writeRichMultiBatchArrowFile("dictionary-scan.arrow", 2, 4);
    try (ArrowFileColumnReaderFactory factory = new ArrowFileColumnReaderFactory(file, Set.of("color"))) {
      ColumnReader color = factory.getColumnReader("color");
      assertEquals(color.getString(5), "blue");
      List<String> firstValuePerBatch = new ArrayList<>();
      assertEquals(factory.scanBatches(Set.of("color"),
          (startDocId, reader) -> firstValuePerBatch.add(reader.getString(0))), 6);
      assertEquals(firstValuePerBatch, List.of("red", "blue"));
      // The cursor is back on the same batch, but the original dictionary-decoded vector was released.
      assertEquals(color.getString(5), "blue");
    }
  }

  /// Multi-value column end-to-end across a batch boundary: a multi-batch Arrow file with an MV int
  /// column, built row-major and column-major. Exercises the column-major MV path through
  /// `NormalizedColumnReader` (Object\[\] standardisation) and the batch-bounded reader's MV reads
  /// across batches, asserting per-docId MV equality with the row-major segment.
  @Test
  public void testMultiValueMultiBatchEquivalence()
      throws Exception {
    File arrowFile = writeMultiValueMultiBatchArrowFile("mv-multi.arrow", 2, 4); // 8 docs
    String[] columns = {"id", "intArr"};

    org.apache.pinot.spi.data.Schema schema = new org.apache.pinot.spi.data.Schema.SchemaBuilder()
        .setSchemaName(TABLE_NAME)
        .addSingleValueDimension("id", DataType.INT)
        .addMultiValueDimension("intArr", DataType.INT)
        .build();

    File rowMajorSeg = buildSegment(arrowFile, "mvRow", schema, TABLE_CONFIG, false);
    File columnarSeg = buildSegment(arrowFile, "mvCol", schema, TABLE_CONFIG, true);

    assertSegmentMetadataEquivalence(rowMajorSeg, columnarSeg);
    assertPerDocRecordEquivalence(rowMajorSeg, columnarSeg, columns);
  }

  private File writeMultiValueMultiBatchArrowFile(String fileName, int batchCount, int rowsPerBatch)
      throws IOException {
    File out = _tempDir.resolve(fileName).toFile();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      Field idField = new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null);
      Field elementField = new Field("element", FieldType.nullable(new ArrowType.Int(32, true)), null);
      Field listField = new Field("intArr", FieldType.nullable(ArrowType.List.INSTANCE),
          List.of(elementField));
      Schema arrowSchema = new Schema(Arrays.asList(idField, listField));

      try (VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator);
          FileOutputStream fos = new FileOutputStream(out);
          FileChannel channel = fos.getChannel();
          ArrowFileWriter writer = new ArrowFileWriter(root, null, channel)) {
        IntVector idVec = (IntVector) root.getVector("id");
        ListVector listVec = (ListVector) root.getVector("intArr");

        writer.start();
        int g = 0;
        for (int b = 0; b < batchCount; b++) {
          idVec.allocateNew(rowsPerBatch);
          listVec.allocateNew();
          UnionListWriter listWriter = listVec.getWriter();
          for (int i = 0; i < rowsPerBatch; i++) {
            idVec.set(i, g);
            listWriter.setPosition(i);
            listWriter.startList();
            for (int k = 0; k <= g % 2; k++) {   // length 1 or 2; no null / empty elements
              listWriter.integer().writeInt(g * 10 + k);
            }
            listWriter.endList();
            g++;
          }
          idVec.setValueCount(rowsPerBatch);
          listVec.setValueCount(rowsPerBatch);
          root.setRowCount(rowsPerBatch);
          writer.writeBatch();
        }
        writer.end();
      }
    }
    return out;
  }

  /// The per-value transformers of the row-major build, applied column-major: a FLOAT / DOUBLE `NaN` turns null and
  /// `-0.0` turns `0.0` (on the typed path of the single-value columns and in a multi-value column), a BIG_DECIMAL
  /// loses its trailing zeros, an over-long STRING is trimmed and one with a null character is cut there, with
  /// `continueOnError` a string that is not a number turns null in an INT column, an empty array turns null, with
  /// `rowTimeValueCheck` an out-of-range time value turns null, and a schema column the file does not have is null in
  /// every document. Asserts per-docId value and null-flag equality, metadata equivalence, and the same incomplete and
  /// sanitized record counts as the row-major segment built from the same file.
  @Test
  public void testValueTransformEquivalence()
      throws Exception {
    File arrowFile = writeValueTransformArrowFile("value-transform.arrow");
    org.apache.pinot.spi.data.Schema schema = valueTransformSchema(1_600_000_000_000L);
    String[] columns =
        {"id", "floatCol", "doubleCol", "decimalCol", "stringCol", "intFromString", "floatArr", "ts", "missingCol"};

    SegmentIndexCreationDriver rowMajorDriver =
        buildSegmentDriver(arrowFile, "transformRow", schema, valueTransformTableConfig(), false);
    SegmentIndexCreationDriver columnarDriver =
        buildSegmentDriver(arrowFile, "transformCol", schema, valueTransformTableConfig(), true);

    assertSegmentMetadataEquivalence(rowMajorDriver.getOutputDirectory(), columnarDriver.getOutputDirectory());
    assertPerDocRecordEquivalence(rowMajorDriver.getOutputDirectory(), columnarDriver.getOutputDirectory(), columns);
    // The out-of-range time and the string that is not a number make 2 of every 4 documents incomplete, and the
    // over-long string and the string with a null character make 2 of every 4 sanitized
    for (SegmentIndexCreationDriver driver : List.of(rowMajorDriver, columnarDriver)) {
      assertEquals(driver.getIncompleteRowsFound(), VALUE_TRANSFORM_ROW_COUNT / 2);
      assertEquals(driver.getSanitizedRowsFound(), VALUE_TRANSFORM_ROW_COUNT / 2);
    }
  }

  /// A UUID primary key of an upsert table that is not in canonical form, in upper case or without dashes, turns null
  /// with `continueOnError` and counts as an incomplete record, as in the row-major build.
  @Test
  public void testNonCanonicalUuidPrimaryKeyEquivalence()
      throws Exception {
    File arrowFile = writeUuidArrowFile("uuid.arrow");
    org.apache.pinot.spi.data.Schema schema = new org.apache.pinot.spi.data.Schema.SchemaBuilder()
        .setSchemaName(TABLE_NAME)
        .addSingleValueDimension("id", DataType.INT)
        .addSingleValueDimension("uuidKey", DataType.UUID)
        .setPrimaryKeyColumns(List.of("uuidKey"))
        .build();
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setContinueOnError(true);
    TableConfig tableConfig = new TableConfigBuilder(TableType.REALTIME)
        .setTableName(TABLE_NAME)
        .setUpsertConfig(new UpsertConfig(UpsertConfig.Mode.FULL))
        .setNullHandlingEnabled(true)
        .setIngestionConfig(ingestionConfig)
        .build();

    SegmentIndexCreationDriver rowMajorDriver = buildSegmentDriver(arrowFile, "uuidRow", schema, tableConfig, false);
    SegmentIndexCreationDriver columnarDriver = buildSegmentDriver(arrowFile, "uuidCol", schema, tableConfig, true);

    assertSegmentMetadataEquivalence(rowMajorDriver.getOutputDirectory(), columnarDriver.getOutputDirectory());
    assertPerDocRecordEquivalence(rowMajorDriver.getOutputDirectory(), columnarDriver.getOutputDirectory(),
        new String[]{"id", "uuidKey"});
    assertEquals(rowMajorDriver.getIncompleteRowsFound(), 2);
    assertEquals(columnarDriver.getIncompleteRowsFound(), 2);
  }

  /// Writes 4 rows whose `uuidKey` is a canonical UUID, a UUID in upper case, null, and a UUID without dashes.
  private File writeUuidArrowFile(String fileName)
      throws IOException {
    String[] uuids = {
        "123e4567-e89b-12d3-a456-426614174000", "123E4567-E89B-12D3-A456-426614174001", null,
        "123e4567e89b12d3a456426614174003"
    };
    Field idField = new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null);
    Field uuidField = new Field("uuidKey", FieldType.nullable(new ArrowType.Utf8()), null);

    File out = _tempDir.resolve(fileName).toFile();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(idField, uuidField)), allocator);
        FileOutputStream fos = new FileOutputStream(out);
        FileChannel channel = fos.getChannel();
        ArrowFileWriter writer = new ArrowFileWriter(root, null, channel)) {
      IntVector idVec = (IntVector) root.getVector("id");
      VarCharVector uuidVec = (VarCharVector) root.getVector("uuidKey");
      root.allocateNew();
      for (int i = 0; i < uuids.length; i++) {
        idVec.setSafe(i, i);
        if (uuids[i] != null) {
          uuidVec.setSafe(i, uuids[i].getBytes(StandardCharsets.UTF_8));
        } else {
          uuidVec.setNull(i);
        }
      }
      root.setRowCount(uuids.length);

      writer.start();
      writer.writeBatch();
      writer.end();
    }
    return out;
  }

  /// A time column whose default null value is outside the valid range takes the current time as its default, as in the
  /// row-major build. The statistics and the indexes of the column-major build hold the same value: it is the max of
  /// the column, above every valid time of the fixture, and each null or out-of-range time document reads it.
  @Test
  public void testCurrentTimeDefaultTimeValue()
      throws Exception {
    File arrowFile = writeValueTransformArrowFile("current-time-default.arrow");
    // The default null value of a LONG time column is Long.MIN_VALUE, outside the valid range
    File columnarSeg =
        buildSegment(arrowFile, "currentTimeDefault", valueTransformSchema(null), valueTransformTableConfig(), true);

    IndexSegment segment = ImmutableSegmentLoader.load(columnarSeg, ReadMode.heap);
    try {
      long maxTime = (Long) segment.getSegmentMetadata().getColumnMetadataFor("ts").getMaxValue();
      assertTrue(TimeUtils.timeValueInValidRange(maxTime));
      GenericRow row = new GenericRow();
      int numNullTimeDocs = 0;
      for (int docId = 0; docId < VALUE_TRANSFORM_ROW_COUNT; docId++) {
        row.clear();
        segment.getRecord(docId, row);
        if (row.isNullValue("ts")) {
          assertEquals(row.getValue("ts"), maxTime);
          numNullTimeDocs++;
        }
      }
      assertEquals(numNullTimeDocs, VALUE_TRANSFORM_ROW_COUNT / 2);
    } finally {
      segment.destroy();
    }
  }

  private static org.apache.pinot.spi.data.Schema valueTransformSchema(@Nullable Long defaultTimeValue) {
    return new org.apache.pinot.spi.data.Schema.SchemaBuilder()
        .setSchemaName(TABLE_NAME)
        .addSingleValueDimension("id", DataType.INT)
        .addSingleValueDimension("floatCol", DataType.FLOAT)
        .addSingleValueDimension("doubleCol", DataType.DOUBLE)
        .addSingleValueDimension("decimalCol", DataType.BIG_DECIMAL)
        .addDimensionField("stringCol", DataType.STRING, spec -> spec.setMaxLength(5))
        .addSingleValueDimension("intFromString", DataType.INT)
        .addMultiValueDimension("floatArr", DataType.FLOAT)
        .addDateTime("ts", DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS", defaultTimeValue, null)
        .addSingleValueDimension("missingCol", DataType.INT)
        .build();
  }

  private static TableConfig valueTransformTableConfig() {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setRowTimeValueCheck(true);
    ingestionConfig.setContinueOnError(true);
    return new TableConfigBuilder(TableType.OFFLINE)
        .setTableName(TABLE_NAME)
        .setTimeColumnName("ts")
        .setNullHandlingEnabled(true)
        .setIngestionConfig(ingestionConfig)
        .build();
  }

  /// Writes `VALUE_TRANSFORM_ROW_COUNT` rows in batches of 4, one row per pattern, so that each column holds a null and
  /// the values the per-value transformers rewrite in every batch:
  /// - `floatCol`: null, `-0.0`, `NaN`, a plain value
  /// - `doubleCol`: `-0.0`, `NaN`, null, a plain value
  /// - `decimalCol`: `1.500`, null, `2.000`, a value without trailing zeros
  /// - `stringCol` (max length 5): a value of length 5, a longer value, null, a value with a null character
  /// - `intFromString` (a string read into an INT column): a number, null, a string that is not a number, a number
  /// - `floatArr`: `[1.0, NaN]`, `[NaN]`, `[-0.0, 2.0]`, `[]`
  /// - `ts`: a valid time, a time in 1970 (outside the valid range), null, a valid time
  private File writeValueTransformArrowFile(String fileName)
      throws IOException {
    ArrowType floatType = new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
    Field idField = new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null);
    Field floatField = new Field("floatCol", FieldType.nullable(floatType), null);
    Field doubleField =
        new Field("doubleCol", FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)), null);
    Field decimalField = new Field("decimalCol", FieldType.nullable(new ArrowType.Decimal(10, 3, 128)), null);
    Field stringField = new Field("stringCol", FieldType.nullable(new ArrowType.Utf8()), null);
    Field intFromStringField = new Field("intFromString", FieldType.nullable(new ArrowType.Utf8()), null);
    Field floatArrField = new Field("floatArr", FieldType.nullable(ArrowType.List.INSTANCE),
        List.of(new Field("element", FieldType.nullable(floatType), null)));
    Field tsField = new Field("ts", FieldType.nullable(new ArrowType.Int(64, true)), null);
    Schema arrowSchema = new Schema(List.of(idField, floatField, doubleField, decimalField, stringField,
        intFromStringField, floatArrField, tsField));

    File out = _tempDir.resolve(fileName).toFile();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator);
        FileOutputStream fos = new FileOutputStream(out);
        FileChannel channel = fos.getChannel();
        ArrowFileWriter writer = new ArrowFileWriter(root, null, channel)) {
      IntVector idVec = (IntVector) root.getVector("id");
      Float4Vector floatVec = (Float4Vector) root.getVector("floatCol");
      Float8Vector doubleVec = (Float8Vector) root.getVector("doubleCol");
      DecimalVector decimalVec = (DecimalVector) root.getVector("decimalCol");
      VarCharVector stringVec = (VarCharVector) root.getVector("stringCol");
      VarCharVector intFromStringVec = (VarCharVector) root.getVector("intFromString");
      BigIntVector tsVec = (BigIntVector) root.getVector("ts");

      writer.start();
      for (int startId = 0; startId < VALUE_TRANSFORM_ROW_COUNT; startId += 4) {
        root.allocateNew();
        UnionListWriter floatArrWriter = ((ListVector) root.getVector("floatArr")).getWriter();
        for (int i = 0; i < 4; i++) {
          int id = startId + i;
          idVec.setSafe(i, id);
          floatArrWriter.setPosition(i);
          floatArrWriter.startList();
          switch (i) {
            case 0:
              floatVec.setNull(i);
              doubleVec.setSafe(i, -0.0d);
              decimalVec.setSafe(i, new BigDecimal("1.500"));
              stringVec.setSafe(i, "short".getBytes(StandardCharsets.UTF_8));
              intFromStringVec.setSafe(i, Integer.toString(id).getBytes(StandardCharsets.UTF_8));
              floatArrWriter.float4().writeFloat4(1.0f);
              floatArrWriter.float4().writeFloat4(Float.NaN);
              tsVec.setSafe(i, 1_700_000_000_000L + id);
              break;
            case 1:
              floatVec.setSafe(i, -0.0f);
              doubleVec.setSafe(i, Double.NaN);
              decimalVec.setNull(i);
              stringVec.setSafe(i, "longer than five".getBytes(StandardCharsets.UTF_8));
              intFromStringVec.setNull(i);
              floatArrWriter.float4().writeFloat4(Float.NaN);
              tsVec.setSafe(i, 5L);
              break;
            case 2:
              floatVec.setSafe(i, Float.NaN);
              doubleVec.setNull(i);
              decimalVec.setSafe(i, new BigDecimal("2.000"));
              stringVec.setNull(i);
              intFromStringVec.setSafe(i, "abc".getBytes(StandardCharsets.UTF_8));
              floatArrWriter.float4().writeFloat4(-0.0f);
              floatArrWriter.float4().writeFloat4(2.0f);
              tsVec.setNull(i);
              break;
            default:
              floatVec.setSafe(i, id * 1.5f);
              doubleVec.setSafe(i, id * 2.5d);
              decimalVec.setSafe(i, new BigDecimal(id + ".125"));
              stringVec.setSafe(i, "ab\0cd".getBytes(StandardCharsets.UTF_8));
              intFromStringVec.setSafe(i, Integer.toString(id).getBytes(StandardCharsets.UTF_8));
              tsVec.setSafe(i, 1_700_000_000_000L + id);
              break;
          }
          floatArrWriter.endList();
        }
        root.setRowCount(4);
        writer.writeBatch();
      }
      writer.end();
    }
    return out;
  }

  /// Builds a segment from the Arrow file, column-major through [ArrowFileColumnReaderFactory] when `columnar` is set
  /// and row-major through [ArrowRecordReader] otherwise. Returns the segment directory.
  private File buildSegment(File arrowFile, String segmentName, org.apache.pinot.spi.data.Schema schema,
      TableConfig tableConfig, boolean columnar)
      throws Exception {
    return buildSegmentDriver(arrowFile, segmentName, schema, tableConfig, columnar).getOutputDirectory();
  }

  /// Builds a segment as [#buildSegment] does, and returns the driver that built it.
  private SegmentIndexCreationDriver buildSegmentDriver(File arrowFile, String segmentName,
      org.apache.pinot.spi.data.Schema schema, TableConfig tableConfig, boolean columnar)
      throws Exception {
    SegmentGeneratorConfig config = newSegmentConfig(segmentName, schema, tableConfig);
    SegmentIndexCreationDriver driver;
    if (columnar) {
      try (ArrowFileColumnReaderFactory factory =
          new ArrowFileColumnReaderFactory(arrowFile, schema.getPhysicalColumnNames())) {
        driver = new SegmentIndexCreationDriver(config, factory);
        driver.build();
      }
    } else {
      try (ArrowRecordReader reader = new ArrowRecordReader()) {
        reader.init(arrowFile, null, null);
        driver = new SegmentIndexCreationDriver(config, reader);
        driver.build();
      }
    }
    return driver;
  }

  /// Builds a segment column-major from Arrow IPC stream bytes through [ArrowColumnReaderFactory], without touching a
  /// file. Returns the segment directory.
  private File buildSegmentInMemoryColumnar(byte[] streamBytes, String segmentName)
      throws Exception {
    org.apache.pinot.spi.data.Schema schema = fixturePinotSchema();
    SegmentGeneratorConfig config = newSegmentConfig(segmentName, schema, TABLE_CONFIG);
    // Caller manages the allocator and the ArrowStreamReader; the factory borrows them.
    try (RootAllocator callerAllocator = new RootAllocator(Long.MAX_VALUE);
        ArrowStreamReader streamReader = new ArrowStreamReader(
            Channels.newChannel(new ByteArrayInputStream(streamBytes)), callerAllocator);
        ArrowColumnReaderFactory factory =
            new ArrowColumnReaderFactory(streamReader, callerAllocator, schema.getPhysicalColumnNames())) {
      new SegmentIndexCreationDriver(config, factory).build();
    }
    return new File(config.getOutDir(), segmentName);
  }

  private SegmentGeneratorConfig newSegmentConfig(String segmentName, org.apache.pinot.spi.data.Schema schema,
      TableConfig tableConfig) {
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(tableConfig, schema);
    config.setOutDir(_tempDir.resolve("build-" + segmentName).toFile().getAbsolutePath());
    config.setSegmentName(segmentName);
    return config;
  }

  private File writeRichMultiBatchArrowFile(String fileName, int... batchSizes)
      throws IOException {
    String[] palette = {"red", "green", "blue"};
    DictionaryEncoding encoding = new DictionaryEncoding(1L, false, new ArrowType.Int(32, true));
    File out = _tempDir.resolve(fileName).toFile();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      VarCharVector dictVec = new VarCharVector("color-dict", allocator);
      dictVec.allocateNew();
      for (int i = 0; i < palette.length; i++) {
        dictVec.setSafe(i, palette[i].getBytes(StandardCharsets.UTF_8));
      }
      dictVec.setValueCount(palette.length);
      Dictionary dictionary = new Dictionary(dictVec, encoding);
      DictionaryProvider.MapDictionaryProvider provider = new DictionaryProvider.MapDictionaryProvider();
      provider.put(dictionary);
      try {
        Field idField = new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null);
        // "color" is an Int32 index vector carrying the dictionary encoding.
        Field colorField = new Field("color", new FieldType(true, new ArrowType.Int(32, true), encoding), null);
        Field scoreField = new Field("score", FieldType.nullable(new ArrowType.Int(32, true)), null);
        Field flagField = new Field("flag", FieldType.nullable(new ArrowType.Bool()), null);
        Field tsField =
            new Field("ts", FieldType.nullable(new ArrowType.Timestamp(TimeUnit.MILLISECOND, null)), null);
        Schema arrowSchema = new Schema(Arrays.asList(idField, colorField, scoreField, flagField, tsField));

        try (VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator);
            FileOutputStream fos = new FileOutputStream(out);
            FileChannel channel = fos.getChannel();
            ArrowFileWriter writer = new ArrowFileWriter(root, provider, channel)) {
          IntVector idVec = (IntVector) root.getVector("id");
          IntVector colorVec = (IntVector) root.getVector("color");
          IntVector scoreVec = (IntVector) root.getVector("score");
          BitVector flagVec = (BitVector) root.getVector("flag");
          TimeStampMilliVector tsVec = (TimeStampMilliVector) root.getVector("ts");

          writer.start();
          int g = 0;
          for (int rowsPerBatch : batchSizes) {
            idVec.allocateNew(rowsPerBatch);
            colorVec.allocateNew(rowsPerBatch);
            scoreVec.allocateNew(rowsPerBatch);
            flagVec.allocateNew(rowsPerBatch);
            tsVec.allocateNew(rowsPerBatch);
            for (int i = 0; i < rowsPerBatch; i++) {
              idVec.set(i, g);                        // ascending -> sorted across batches
              colorVec.set(i, g % palette.length);    // dictionary index
              if (g % 5 == 0) {
                scoreVec.setNull(i);                  // nulls at 0,5,10,15,20,25 -> cross batch boundaries
              } else {
                scoreVec.set(i, g * 7);
              }
              if (g % 12 == 7) {
                flagVec.setNull(i);
              } else {
                flagVec.set(i, g % 2);
              }
              tsVec.set(i, 1_700_000_000_000L + g);
              g++;
            }
            idVec.setValueCount(rowsPerBatch);
            colorVec.setValueCount(rowsPerBatch);
            scoreVec.setValueCount(rowsPerBatch);
            flagVec.setValueCount(rowsPerBatch);
            tsVec.setValueCount(rowsPerBatch);
            root.setRowCount(rowsPerBatch);
            writer.writeBatch();
          }
          writer.end();
        }
      } finally {
        dictVec.close();
      }
    }
    return out;
  }

  private static void assertIndexPayloadEquivalence(File expected, File actual)
      throws IOException {
    Path expectedIndexes = SegmentDirectoryPaths.findSegmentDirectory(expected).toPath()
        .resolve(V1Constants.INDEX_FILE_NAME);
    Path actualIndexes = SegmentDirectoryPaths.findSegmentDirectory(actual).toPath()
        .resolve(V1Constants.INDEX_FILE_NAME);
    assertEquals(Files.mismatch(expectedIndexes, actualIndexes), -1L, "Packed index payloads differ");
  }

  private void assertSegmentMetadataEquivalence(File rowMajorSegmentDir, File columnarSegmentDir)
      throws Exception {
    IndexSegment rowMajorSegment = ImmutableSegmentLoader.load(rowMajorSegmentDir, ReadMode.heap);
    IndexSegment columnarSegment = ImmutableSegmentLoader.load(columnarSegmentDir, ReadMode.heap);
    try {
      SegmentMetadata rowMajorMeta = rowMajorSegment.getSegmentMetadata();
      SegmentMetadata columnarMeta = columnarSegment.getSegmentMetadata();

      assertEquals(columnarMeta.getTotalDocs(), rowMajorMeta.getTotalDocs(),
          "Segment-level doc count must match between row-major and columnar builds");

      // Compare only the user-defined columns — virtual columns ($segmentName, $docId, ...)
      // are populated post-build and their min/max naturally differ across segments.
      for (String column : rowMajorMeta.getAllColumns()) {
        if (column.startsWith("$")) {
          continue;
        }
        ColumnMetadata rmCol = rowMajorMeta.getColumnMetadataFor(column);
        ColumnMetadata colCol = columnarMeta.getColumnMetadataFor(column);
        assertNotNull(rmCol, "Row-major missing column metadata for " + column);
        assertNotNull(colCol, "Columnar missing column metadata for " + column);
        assertEquals(colCol.getCardinality(), rmCol.getCardinality(),
            "Cardinality mismatch on column " + column);
        assertEquals(colCol.getMinValue(), rmCol.getMinValue(),
            "Min value mismatch on column " + column);
        assertEquals(colCol.getMaxValue(), rmCol.getMaxValue(),
            "Max value mismatch on column " + column);
        assertEquals(colCol.getTotalDocs(), rmCol.getTotalDocs(),
            "Per-column doc count mismatch on column " + column);
        assertEquals(colCol.getDataType(), rmCol.getDataType(),
            "Data type mismatch on column " + column);
      }
    } finally {
      rowMajorSegment.destroy();
      columnarSegment.destroy();
    }
  }

  private org.apache.pinot.spi.data.Schema fixturePinotSchema() {
    org.apache.pinot.spi.data.Schema schema = new org.apache.pinot.spi.data.Schema();
    schema.setSchemaName(TABLE_NAME);
    schema.addField(new DimensionFieldSpec("intCol", DataType.INT, true));
    schema.addField(new DimensionFieldSpec("longCol", DataType.LONG, true));
    schema.addField(new DimensionFieldSpec("stringCol", DataType.STRING, true));
    return schema;
  }

  private File writeArrowFileFixture(String fileName)
      throws IOException {
    File out = _tempDir.resolve(fileName).toFile();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot root = VectorSchemaRoot.create(fixtureArrowSchema(), allocator);
        FileOutputStream fos = new FileOutputStream(out);
        FileChannel channel = fos.getChannel();
        ArrowFileWriter writer = new ArrowFileWriter(root, null, channel)) {
      populateFixtureVectors(root);
      writer.start();
      writer.writeBatch();
      writer.end();
    }
    return out;
  }

  private byte[] writeArrowStreamBytes()
      throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot root = VectorSchemaRoot.create(fixtureArrowSchema(), allocator);
        ArrowStreamWriter writer = new ArrowStreamWriter(root, null, Channels.newChannel(out))) {
      populateFixtureVectors(root);
      writer.start();
      writer.writeBatch();
      writer.end();
    }
    return out.toByteArray();
  }

  private Schema fixtureArrowSchema() {
    Field intField = new Field("intCol", FieldType.nullable(new ArrowType.Int(32, true)), null);
    Field longField = new Field("longCol", FieldType.nullable(new ArrowType.Int(64, true)), null);
    Field stringField = new Field("stringCol", FieldType.nullable(new ArrowType.Utf8()), null);
    return new Schema(Arrays.asList(intField, longField, stringField));
  }

  private void populateFixtureVectors(VectorSchemaRoot root) {
    IntVector intVec = (IntVector) root.getVector("intCol");
    BigIntVector longVec = (BigIntVector) root.getVector("longCol");
    VarCharVector stringVec = (VarCharVector) root.getVector("stringCol");

    intVec.allocateNew(ROW_COUNT);
    longVec.allocateNew(ROW_COUNT);
    stringVec.allocateNew(ROW_COUNT * 8, ROW_COUNT);

    for (int i = 0; i < ROW_COUNT; i++) {
      intVec.set(i, i);
      longVec.set(i, (long) i * 1000);
      stringVec.set(i, ("row_" + i).getBytes(StandardCharsets.UTF_8));
    }
    intVec.setValueCount(ROW_COUNT);
    longVec.setValueCount(ROW_COUNT);
    stringVec.setValueCount(ROW_COUNT);
    root.setRowCount(ROW_COUNT);
  }
}
