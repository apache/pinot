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
package org.apache.pinot.perf;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.core.query.pruner.ColumnValueSegmentPruner;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.index.loader.IndexLoadingConfig;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.datasource.DataSourceMetadata;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.spi.config.instance.InstanceDataManagerConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.mockito.Mockito;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;


/// Compares min/max segment pruning over eager and mapped (sidecar-backed) segment metadata.
///
/// Every segment owns a disjoint value range for each column, so each query keeps 1 to 10 segments and prunes the rest
/// using column min/max values only. Segments are generated once under `pinot.bench.dir` and reused by later forks.
/// Forked JVMs only see that property when it is passed with `-jvmArgsAppend -Dpinot.bench.dir=<dir>`, and concurrent
/// runs must use different directories. The 8-thread variants share the loaded segments read-only, as concurrent
/// queries on one server do.
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
public class BenchmarkMappedMetadataPruning {
  private static final String TABLE_NAME = "T";
  private static final int NUM_ROWS = 100;
  private static final long LONG_BASE = 1_000_000_000_000L;
  // Bump when buildSegment() generates different values, so runs never reuse segments from an older layout.
  private static final int DATA_VERSION = 1;
  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName(TABLE_NAME)
      .addSingleValueDimension("I", DataType.INT)
      .addSingleValueDimension("L", DataType.LONG)
      .addSingleValueDimension("D", DataType.DOUBLE)
      .addSingleValueDimension("S", DataType.STRING)
      .build();
  private static final TableConfig TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName(TABLE_NAME).build();

  @State(Scope.Benchmark)
  public static class Segments {
    @Param({"eager", "mapped"})
    public String _metadata;
    @Param({"1000"})
    public int _numSegments;

    List<IndexSegment> _segments;

    @Setup(Level.Trial)
    public void setUp()
        throws Exception {
      String baseDir = System.getProperty("pinot.bench.dir",
          new File(FileUtils.getTempDirectory(), "pinot-mapped-pruning-bench").getPath());
      // Segments built from another schema, row count, or value layout land in a different directory.
      int dataKey = Objects.hash(SCHEMA.toSingleLineJsonString(), NUM_ROWS, LONG_BASE, DATA_VERSION);
      File dataDir = new File(baseDir, "s" + _numSegments + "-" + Integer.toHexString(dataKey));
      File marker = new File(dataDir, "_complete");
      if (!marker.isFile()) {
        FileUtils.deleteQuietly(dataDir);
        for (int i = 0; i < _numSegments; i++) {
          buildSegment(dataDir, i);
        }
        FileUtils.touch(marker);
      }
      boolean mapped = "mapped".equals(_metadata);
      PinotConfiguration instanceConfig = new PinotConfiguration(
          Map.of(IndexLoadingConfig.MAPPED_SEGMENT_METADATA_ENABLED, mapped));
      IndexLoadingConfig indexLoadingConfig =
          new IndexLoadingConfig(instanceDataManagerConfig(instanceConfig), TABLE_CONFIG, SCHEMA);
      _segments = new ArrayList<>(_numSegments);
      for (int i = 0; i < _numSegments; i++) {
        IndexSegment segment = ImmutableSegmentLoader.load(new File(dataDir, "seg_" + i), indexLoadingConfig);
        if (((SegmentMetadataImpl) segment.getSegmentMetadata()).isMapped() != mapped) {
          throw new IllegalStateException("Unexpected metadata mode for segment " + i);
        }
        _segments.add(segment);
      }
      // Compact the loaded segments as a long-running server's collections would. Otherwise early iterations measure
      // the layout segment loading left in eden, and mapped results shift at the first young collection.
      System.gc();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
      for (IndexSegment segment : _segments) {
        segment.destroy();
      }
    }
  }

  @State(Scope.Benchmark)
  public static class PruneQuery {
    @Param({"EQ", "RANGE", "IN8", "LONG_RANGE", "DOUBLE_EQ", "STRING_EQ", "AND3"})
    public String _predicate;

    ColumnValueSegmentPruner _pruner;
    QueryContext _query;

    @Setup(Level.Trial)
    public void setUp() {
      _pruner = new ColumnValueSegmentPruner();
      _pruner.init(new PinotConfiguration());
      _query = QueryContextConverterUtils.getQueryContext("SELECT COUNT(*) FROM T WHERE " + filter(_predicate));
      _query.setSchema(SCHEMA);
    }
  }

  static Schema schema() {
    return SCHEMA;
  }

  private static String filter(String predicate) {
    switch (predicate) {
      case "EQ":
        return "I = 500500";
      case "RANGE":
        return "I BETWEEN 500000 AND 509999";
      case "IN8":
        return "I IN (100100, 200200, 300300, 400400, 500500, 600600, 700700, 800800)";
      case "LONG_RANGE":
        return "L BETWEEN " + (LONG_BASE + 500_000) + " AND " + (LONG_BASE + 509_999);
      case "DOUBLE_EQ":
        return "D = 5005.0";
      case "STRING_EQ":
        return "S = 'k00500_050'";
      case "AND3":
        return "L >= " + LONG_BASE + " AND D < 100000.0 AND I BETWEEN 500000 AND 509999";
      default:
        throw new IllegalArgumentException(predicate);
    }
  }

  private static void buildSegment(File dataDir, int segmentId)
      throws Exception {
    List<GenericRow> rows = new ArrayList<>(NUM_ROWS);
    for (int j = 0; j < NUM_ROWS; j++) {
      // Rows 0 and NUM_ROWS - 1 pin each segment's bounds to [id * 1000, id * 1000 + 999].
      int offset = j == 0 ? 0 : j == NUM_ROWS - 1 ? 999 : (j * 37) % 1000;
      GenericRow row = new GenericRow();
      row.putValue("I", segmentId * 1000 + offset);
      row.putValue("L", LONG_BASE + segmentId * 1000L + offset);
      row.putValue("D", segmentId * 10.0 + offset / 100.0);
      row.putValue("S", String.format("k%05d_%03d", segmentId, offset));
      rows.add(row);
    }
    SegmentGeneratorConfig config = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA);
    config.setOutDir(dataDir.getPath());
    config.setTableName(TABLE_NAME);
    config.setSegmentName("seg_" + segmentId);
    SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
    try (RecordReader recordReader = new GenericRowRecordReader(rows)) {
      driver.init(config, recordReader);
      driver.build();
    }
  }

  /// Supplies only the instance properties that [IndexLoadingConfig] reads; everything else is unset.
  private static InstanceDataManagerConfig instanceDataManagerConfig(PinotConfiguration config) {
    InstanceDataManagerConfig instanceDataManagerConfig = Mockito.mock(InstanceDataManagerConfig.class);
    Mockito.when(instanceDataManagerConfig.getConfig()).thenReturn(config);
    return instanceDataManagerConfig;
  }

  @Benchmark
  @Threads(1)
  public List<IndexSegment> prune(Segments segments, PruneQuery query) {
    return query._pruner.prune(segments._segments, query._query);
  }

  @Benchmark
  @Threads(8)
  public List<IndexSegment> prune8Threads(Segments segments, PruneQuery query) {
    return query._pruner.prune(segments._segments, query._query);
  }

  @Benchmark
  @Threads(1)
  public long readMinMax(Segments segments) {
    return sumIntBounds(segments._segments);
  }

  @Benchmark
  @Threads(8)
  public long readMinMax8Threads(Segments segments) {
    return sumIntBounds(segments._segments);
  }

  /// Reads both bounds of one INT column per segment, as the selection ORDER BY pruner and combine operators do.
  private static long sumIntBounds(List<IndexSegment> segments) {
    long sum = 0;
    for (IndexSegment segment : segments) {
      DataSourceMetadata metadata = segment.getDataSource("I", SCHEMA).getDataSourceMetadata();
      sum += ((Number) metadata.getMinValue()).longValue() + ((Number) metadata.getMaxValue()).longValue();
    }
    return sum;
  }
}
