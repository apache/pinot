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
package org.apache.pinot.core.operator.streaming;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.common.datatable.DataTable.MetadataKey;
import org.apache.pinot.core.common.Operator;
import org.apache.pinot.core.operator.blocks.InstanceResponseBlock;
import org.apache.pinot.core.operator.blocks.results.BaseResultsBlock;
import org.apache.pinot.core.operator.blocks.results.GroupByResultsBlock;
import org.apache.pinot.core.operator.blocks.results.MetadataResultsBlock;
import org.apache.pinot.core.operator.combine.BaseCombineOperator;
import org.apache.pinot.core.plan.CombinePlanNode;
import org.apache.pinot.core.plan.PlanNode;
import org.apache.pinot.core.plan.maker.InstancePlanMakerImplV2;
import org.apache.pinot.core.plan.maker.PlanMaker;
import org.apache.pinot.core.query.aggregation.groupby.offheap.OffHeapGroupByBufferPool;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.query.request.context.utils.QueryContextConverterUtils;
import org.apache.pinot.segment.local.indexsegment.immutable.ImmutableSegmentLoader;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriver;
import org.apache.pinot.segment.local.segment.readers.GenericRowRecordReader;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.SegmentContext;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.memory.PinotDataBuffer;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.spi.utils.ReadMode;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.testng.Assert.*;


/// Test for [StreamingGroupByCombineOperator].
public class StreamingGroupByCombineOperatorTest {
  private static final File TEMP_DIR =
      new File(FileUtils.getTempDirectory(), "StreamingGroupByCombineOperatorTest");
  private static final String RAW_TABLE_NAME = "testTable";
  private static final String SEGMENT_NAME_PREFIX = "testSegment_";

  private static final int NUM_SEGMENTS = 4;
  // Each segment has 100 rows with 50 distinct group keys (groupColumn values 0..49)
  // Each group key appears twice per segment with intColumn values that sum to a known total
  private static final int NUM_RECORDS_PER_SEGMENT = 100;
  private static final int NUM_DISTINCT_GROUPS = 50;

  private static final String GROUP_BY_SUM = "SELECT groupColumn, SUM(intColumn) FROM testTable GROUP BY groupColumn";

  private static final String GROUP_COLUMN = "groupColumn";
  private static final String INT_COLUMN = "intColumn";
  private static final TableConfig TABLE_CONFIG =
      new TableConfigBuilder(TableType.OFFLINE).setTableName(RAW_TABLE_NAME).build();
  private static final Schema SCHEMA = new Schema.SchemaBuilder()
      .addSingleValueDimension(GROUP_COLUMN, FieldSpec.DataType.INT)
      .addMetric(INT_COLUMN, FieldSpec.DataType.LONG)
      .build();

  private static final PlanMaker PLAN_MAKER = new InstancePlanMakerImplV2();
  private static final ExecutorService EXECUTOR = Executors.newCachedThreadPool();

  private List<IndexSegment> _indexSegments;

  @BeforeClass
  public void setUp()
      throws Exception {
    FileUtils.deleteDirectory(TEMP_DIR);
    _indexSegments = new ArrayList<>(NUM_SEGMENTS);
    for (int i = 0; i < NUM_SEGMENTS; i++) {
      _indexSegments.add(createOfflineSegment(i));
    }
  }

  /// Creates a segment where each of 50 group keys appears twice.
  /// For group key g, the two intColumn values are (g + 1) and (g + 1), so sum per group per segment = 2 * (g + 1).
  private IndexSegment createOfflineSegment(int index)
      throws Exception {
    List<GenericRow> records = new ArrayList<>(NUM_RECORDS_PER_SEGMENT);
    for (int i = 0; i < NUM_DISTINCT_GROUPS; i++) {
      for (int j = 0; j < 2; j++) {
        GenericRow record = new GenericRow();
        record.putValue(GROUP_COLUMN, i);
        record.putValue(INT_COLUMN, (long) (i + 1));
        records.add(record);
      }
    }

    SegmentGeneratorConfig segmentGeneratorConfig = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA);
    segmentGeneratorConfig.setTableName(RAW_TABLE_NAME);
    String segmentName = SEGMENT_NAME_PREFIX + index;
    segmentGeneratorConfig.setSegmentName(segmentName);
    segmentGeneratorConfig.setOutDir(TEMP_DIR.getPath());

    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(segmentGeneratorConfig,
        new GenericRowRecordReader(records));
    driver.build();

    return ImmutableSegmentLoader.load(new File(TEMP_DIR, segmentName), ReadMode.mmap);
  }

  @Test
  public void testStreamingGroupByProducesMultipleBlocks() {
    // Use a very low flush threshold (10 groups) to force multiple flushes with 50 distinct groups
    int flushThreshold = 10;
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT groupColumn, SUM(intColumn) FROM testTable GROUP BY groupColumn");
    queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);

    List<Operator> operators = buildOperators(queryContext);
    StreamingGroupByCombineOperator combineOperator =
        new StreamingGroupByCombineOperator(operators, queryContext, EXECUTOR, flushThreshold);

    // Collect all blocks
    List<GroupByResultsBlock> dataBlocks = new ArrayList<>();
    combineOperator.start();
    try {
      BaseResultsBlock block = combineOperator.nextBlock();
      while (!(block instanceof MetadataResultsBlock)) {
        assertNull(block.getErrorMessages(), "Expected no errors but got: " + block.getErrorMessages());
        assertTrue(block instanceof GroupByResultsBlock, "Expected GroupByResultsBlock but got: " + block.getClass());
        dataBlocks.add((GroupByResultsBlock) block);
        block = combineOperator.nextBlock();
      }
    } finally {
      combineOperator.stop();
    }

    // With 50 distinct groups and a flush threshold of 10, we should get multiple data blocks
    assertTrue(dataBlocks.size() > 1,
        "Expected multiple data blocks but got " + dataBlocks.size());

    // Merge all partial results to verify correctness
    // Each group key g should have SUM(intColumn) = NUM_SEGMENTS * 2 * (g + 1)
    Map<Integer, Double> groupSums = new HashMap<>();
    for (GroupByResultsBlock dataBlock : dataBlocks) {
      List<Object[]> rows = dataBlock.getRows();
      for (Object[] row : rows) {
        int groupKey = (int) row[0];
        double sum = ((Number) row[1]).doubleValue();
        groupSums.merge(groupKey, sum, Double::sum);
      }
    }

    assertEquals(groupSums.size(), NUM_DISTINCT_GROUPS, "Expected " + NUM_DISTINCT_GROUPS + " distinct groups");
    for (int g = 0; g < NUM_DISTINCT_GROUPS; g++) {
      double expectedSum = NUM_SEGMENTS * 2.0 * (g + 1);
      assertEquals(groupSums.get(g), expectedSum, 0.001,
          "Incorrect sum for group " + g);
    }
  }

  @Test
  public void testHighThresholdProducesSingleBlock() {
    // With a threshold higher than total groups, should produce a single data block
    int flushThreshold = 10000;
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT groupColumn, SUM(intColumn) FROM testTable GROUP BY groupColumn");
    queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);

    List<Operator> operators = buildOperators(queryContext);
    StreamingGroupByCombineOperator combineOperator =
        new StreamingGroupByCombineOperator(operators, queryContext, EXECUTOR, flushThreshold);

    List<GroupByResultsBlock> dataBlocks = new ArrayList<>();
    combineOperator.start();
    try {
      BaseResultsBlock block = combineOperator.nextBlock();
      while (!(block instanceof MetadataResultsBlock)) {
        assertNull(block.getErrorMessages());
        dataBlocks.add((GroupByResultsBlock) block);
        block = combineOperator.nextBlock();
      }
    } finally {
      combineOperator.stop();
    }

    // Should get exactly 1 data block since threshold > total distinct groups
    assertEquals(dataBlocks.size(), 1, "Expected single data block with high threshold");
    assertEquals(dataBlocks.get(0).getRows().size(), NUM_DISTINCT_GROUPS);
  }

  @Test
  public void testCountAggregation() {
    int flushThreshold = 10;
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT groupColumn, COUNT(*) FROM testTable GROUP BY groupColumn");
    queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);

    List<Operator> operators = buildOperators(queryContext);
    StreamingGroupByCombineOperator combineOperator =
        new StreamingGroupByCombineOperator(operators, queryContext, EXECUTOR, flushThreshold);

    Map<Integer, Long> groupCounts = new HashMap<>();
    combineOperator.start();
    try {
      BaseResultsBlock block = combineOperator.nextBlock();
      while (!(block instanceof MetadataResultsBlock)) {
        assertNull(block.getErrorMessages());
        for (Object[] row : ((GroupByResultsBlock) block).getRows()) {
          int groupKey = (int) row[0];
          long count = (long) row[1];
          groupCounts.merge(groupKey, count, Long::sum);
        }
        block = combineOperator.nextBlock();
      }
    } finally {
      combineOperator.stop();
    }

    assertEquals(groupCounts.size(), NUM_DISTINCT_GROUPS);
    for (int g = 0; g < NUM_DISTINCT_GROUPS; g++) {
      // Each group appears 2 times per segment * NUM_SEGMENTS
      assertEquals(groupCounts.get(g).longValue(), NUM_SEGMENTS * 2L,
          "Incorrect count for group " + g);
    }
  }

  /// Regression test for a data race in the streaming group-by leaf (see
  /// {@link StreamingGroupByCombineOperator#detachFromWorkerThreadState}).
  ///
  /// <p>The per-segment {@link org.apache.pinot.core.query.aggregation.groupby.DictionaryBasedGroupKeyGenerator}
  /// switches from a per-instance array holder to a REUSED thread-local {@code IntGroupIdMap} once a segment's
  /// group cardinality exceeds {@code maxInitialResultHolderCapacity} (default 10000). If the streaming operator
  /// hands a raw per-segment result to the consumer thread, that consumer iterates the thread-local map while
  /// the producing worker clears/expands it for its next segment — corrupting group ids and blowing past the
  /// result holder bounds. This test forces the thread-local holder (>10000 groups/segment) across many
  /// segments with a low flush threshold, and asserts the merged sums are exact over several iterations.
  @Test
  public void testHighCardinalityConcurrentMergeIsCorrect()
      throws Exception {
    int numSegments = 16;
    // > maxInitialResultHolderCapacity (10000) so the group-key generator uses the reused thread-local
    // IntGroupIdMap instead of the per-instance ArrayBasedHolder.
    int numGroups = 20_000;
    int flushThreshold = 1000;

    File stressDir = new File(FileUtils.getTempDirectory(), "StreamingGroupByCombineOperatorTest_highCard");
    FileUtils.deleteDirectory(stressDir);
    List<IndexSegment> segments = new ArrayList<>(numSegments);
    try {
      for (int i = 0; i < numSegments; i++) {
        segments.add(createHighCardinalitySegment(stressDir, i, numGroups));
      }

      // Run several times: a data race may not manifest on every run.
      for (int iteration = 0; iteration < 5; iteration++) {
        QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
            "SELECT groupColumn, SUM(intColumn) FROM testTable GROUP BY groupColumn LIMIT " + numGroups);
        queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
        // A single worker thread processes all segments sequentially, reusing (and clearing) the same
        // thread-local group-key map for each one, while the consumer (this) thread drains the queue. This
        // maximizes the window in which the consumer reads a per-segment result the worker has since reused.
        queryContext.setMaxExecutionThreads(1);

        List<Operator> operators = new ArrayList<>(numSegments);
        for (IndexSegment segment : segments) {
          operators.add(PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(segment), queryContext).run());
        }
        StreamingGroupByCombineOperator combineOperator =
            new StreamingGroupByCombineOperator(operators, queryContext, EXECUTOR, flushThreshold);

        Map<Integer, Double> groupSums = new HashMap<>();
        combineOperator.start();
        try {
          BaseResultsBlock block = combineOperator.nextBlock();
          while (!(block instanceof MetadataResultsBlock)) {
            assertNull(block.getErrorMessages(), "Iteration " + iteration + " error: " + block.getErrorMessages());
            for (Object[] row : ((GroupByResultsBlock) block).getRows()) {
              groupSums.merge((int) row[0], ((Number) row[1]).doubleValue(), Double::sum);
            }
            block = combineOperator.nextBlock();
          }
        } finally {
          combineOperator.stop();
        }

        assertEquals(groupSums.size(), numGroups, "Iteration " + iteration + ": wrong number of groups");
        for (int g = 0; g < numGroups; g++) {
          // Each group appears once per segment with value (g + 1).
          assertEquals(groupSums.get(g), numSegments * (double) (g + 1), 0.001,
              "Iteration " + iteration + ": incorrect sum for group " + g);
        }
      }
    } finally {
      for (IndexSegment segment : segments) {
        segment.destroy();
      }
      FileUtils.deleteDirectory(stressDir);
    }
  }

  /// Creates a segment with {@code numGroups} distinct group keys, each appearing once with intColumn = key + 1.
  ///
  /// <p>Rows are shuffled with a per-segment seed so the first-seen order of dictionary ids — and therefore the
  /// group-id assigned to each key by the group-key generator — differs across segments. This is essential to
  /// the race regression: if every segment mapped key → group-id identically, a torn cross-segment read of the
  /// reused thread-local map would coincidentally yield correct values. With distinct mappings, reading one
  /// segment's result through another's group ids produces wrong sums (or an out-of-bounds group id).
  private IndexSegment createHighCardinalitySegment(File outDir, int index, int numGroups)
      throws Exception {
    List<GenericRow> records = new ArrayList<>(numGroups);
    for (int g = 0; g < numGroups; g++) {
      GenericRow record = new GenericRow();
      record.putValue(GROUP_COLUMN, g);
      record.putValue(INT_COLUMN, (long) (g + 1));
      records.add(record);
    }
    Collections.shuffle(records, new Random(index + 1L));

    SegmentGeneratorConfig segmentGeneratorConfig = new SegmentGeneratorConfig(TABLE_CONFIG, SCHEMA);
    segmentGeneratorConfig.setTableName(RAW_TABLE_NAME);
    String segmentName = "highCardSegment_" + index;
    segmentGeneratorConfig.setSegmentName(segmentName);
    segmentGeneratorConfig.setOutDir(outDir.getPath());

    SegmentIndexCreationDriver driver = new SegmentIndexCreationDriver(segmentGeneratorConfig,
        new GenericRowRecordReader(records));
    driver.build();

    return ImmutableSegmentLoader.load(new File(outDir, segmentName), ReadMode.mmap);
  }

  /// Covers the pass-through branch of {@link StreamingGroupByCombineOperator#detachFromWorkerThreadState}:
  /// with ORDER BY and segment trim enabled, the per-segment operator emits blocks that already carry (sorted,
  /// trimmed) intermediate records, which must flow through the streaming combine unchanged — including the
  /// groups-trimmed flag.
  @Test
  public void testOrderByWithSegmentTrimPassesTrimmedRecordsThrough() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT groupColumn, SUM(intColumn) FROM testTable GROUP BY groupColumn ORDER BY SUM(intColumn) DESC "
            + "LIMIT 5");
    queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
    // ORDER BY on an aggregation is an unsafe trim, so enabling segment trim makes the effective per-segment trim
    // size max(5 * LIMIT, minSegmentGroupTrimSize) = 25 < 50 groups, forcing each segment down the trim path that
    // produces intermediate-records blocks.
    queryContext.setMinSegmentGroupTrimSize(1);
    int trimSize = 25;

    List<Operator> operators = buildOperators(queryContext);
    StreamingGroupByCombineOperator combineOperator =
        new StreamingGroupByCombineOperator(operators, queryContext, EXECUTOR, 10);

    Map<Integer, Double> groupSums = new HashMap<>();
    combineOperator.start();
    try {
      BaseResultsBlock block = combineOperator.nextBlock();
      while (!(block instanceof MetadataResultsBlock)) {
        assertNull(block.getErrorMessages(), "Expected no errors but got: " + block.getErrorMessages());
        GroupByResultsBlock groupByBlock = (GroupByResultsBlock) block;
        assertTrue(groupByBlock.isGroupsTrimmed(), "Groups-trimmed flag should propagate to the flushed blocks");
        for (Object[] row : groupByBlock.getRows()) {
          groupSums.merge((int) row[0], ((Number) row[1]).doubleValue(), Double::sum);
        }
        block = combineOperator.nextBlock();
      }
      assertEquals(block.getResultsMetadata().get(MetadataKey.GROUPS_TRIMMED.getName()), "true",
          "Groups-trimmed flag should be reported in the final metadata block");
    } finally {
      combineOperator.stop();
    }

    // Every segment keeps its top 25 groups by SUM(intColumn) — groups 25..49, since the per-segment sum is
    // 2 * (g + 1) — and all segments agree on that set, so the merged sums are exact for those groups.
    assertEquals(groupSums.size(), trimSize, "Expected exactly the per-segment trimmed group set");
    for (int g = NUM_DISTINCT_GROUPS - trimSize; g < NUM_DISTINCT_GROUPS; g++) {
      assertEquals(groupSums.get(g), NUM_SEGMENTS * 2.0 * (g + 1), 0.001, "Incorrect sum for group " + g);
    }
  }

  /// Regression test for the group-by key column count used when materializing raw per-segment results (see
  /// {@link StreamingGroupByCombineOperator#detachFromWorkerThreadState}): grouping-set queries carry a synthetic
  /// trailing {@code $groupingId} key column, so the layout must be based on
  /// {@link QueryContext#getNumGroupByKeyColumns()} rather than the number of group-by expressions. With the
  /// expression count, the first aggregation value overwrites the {@code $groupingId} slot and the record comes out
  /// one column narrower than the data schema.
  @Test
  public void testGroupingSetsKeyColumnLayout() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
        "SELECT groupColumn, SUM(intColumn) FROM testTable GROUP BY ROLLUP(groupColumn) LIMIT 100");
    queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
    // Mirror the real MSE leaf-stage setup (InstancePlanMakerImplV2 sets this before building the segment
    // plans): a positive streaming flush threshold selects the streaming combine, which does not derive
    // grouping sets from base groups, so the segment operators must expand per row and emit the $groupingId
    // discriminator directly (grouping-set base aggregation is disabled for this path).
    queryContext.setStreamingGroupByFlushThreshold(10);

    List<Operator> operators = buildOperators(queryContext);
    StreamingGroupByCombineOperator combineOperator =
        new StreamingGroupByCombineOperator(operators, queryContext, EXECUTOR, 10);

    // Keyed on the group value (null for the rollup-total row); the $groupingId discriminator is asserted
    // positionally instead of by value to avoid coupling to the bitmask encoding.
    Map<Integer, Double> groupSums = new HashMap<>();
    combineOperator.start();
    try {
      BaseResultsBlock block = combineOperator.nextBlock();
      while (!(block instanceof MetadataResultsBlock)) {
        assertNull(block.getErrorMessages(), "Expected no errors but got: " + block.getErrorMessages());
        for (Object[] row : ((GroupByResultsBlock) block).getRows()) {
          assertEquals(row.length, 3, "Expected [groupColumn, $groupingId, sum] row layout");
          assertNotNull(row[1], "Missing $groupingId discriminator");
          groupSums.merge((Integer) row[0], ((Number) row[2]).doubleValue(), Double::sum);
        }
        block = combineOperator.nextBlock();
      }
    } finally {
      combineOperator.stop();
    }

    // 50 per-group rows plus the rollup grand-total row (null group value)
    assertEquals(groupSums.size(), NUM_DISTINCT_GROUPS + 1, "Expected all groups plus the rollup total");
    for (int g = 0; g < NUM_DISTINCT_GROUPS; g++) {
      assertEquals(groupSums.get(g), NUM_SEGMENTS * 2.0 * (g + 1), 0.001, "Incorrect sum for group " + g);
    }
    // Per segment, the total over all rows is sum over g of 2 * (g + 1) = 2550
    assertEquals(groupSums.get(null), NUM_SEGMENTS * 2550.0, 0.001, "Incorrect rollup total");
  }

  /// A leaf asked to return FINAL results must not stream: a flushed block holds only a partial aggregate, and one
  /// group key can span several flush windows. `serverReturnFinalResult` comes from an `AggType.DIRECT` leaf
  /// (`is_partitioned_by_group_by_keys`), which has no aggregation above it to merge the pieces back together.
  @Test
  public void testServerReturnFinalResultDoesNotUseStreamingCombine() {
    assertFallsBackToNonStreamingCombine("SET serverReturnFinalResult=true; " + GROUP_BY_SUM);
  }

  /// Same for `serverReturnFinalResultKeyUnpartitioned` (`is_leaf_return_final_result`): a FINAL stage does sit
  /// above, but it merges FINAL results, which double-counts across flushes for functions whose mergeFinalResult
  /// accumulates (e.g. DISTINCTCOUNT sums its inputs).
  @Test
  public void testServerReturnFinalResultKeyUnpartitionedDoesNotUseStreamingCombine() {
    assertFallsBackToNonStreamingCombine("SET serverReturnFinalResultKeyUnpartitioned=true; " + GROUP_BY_SUM);
  }

  @Test
  public void testPlainLeafUsesStreamingCombine() {
    assertEquals(route(GROUP_BY_SUM, 10).getClass(), StreamingGroupByCombineOperator.class);
  }

  /// Asserts that a flush threshold picks exactly the operator the same query gets without one.
  private void assertFallsBackToNonStreamingCombine(String query) {
    assertEquals(route(query, 10).getClass(), route(query, 0).getClass(),
        "A leaf asked to return FINAL results must be combined as if no flush threshold were set");
  }

  /// The final metadata block must report the group limits that a segment reached. The MSE leaf reads its stats
  /// only from that block: [StreamingInstanceResponseOperator] streams the data blocks and drops their metadata.
  /// Without the flags, a leaf truncated at `numGroupsLimit` returns a partial result and reports nothing. The test
  /// reads the metadata from the instance response, which is what the leaf receives.
  @Test
  public void testFinalMetadataBlockReportsNumGroupsLimits() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(GROUP_BY_SUM);
    queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
    // Each segment has 50 groups, so every segment stops at 10 groups and warns at 5
    queryContext.setNumGroupsLimit(10);
    queryContext.setNumGroupsWarningLimit(5);

    Map<String, String> metadata = drainFinalMetadata(queryContext);

    assertEquals(metadata.get(MetadataKey.NUM_GROUPS_LIMIT_REACHED.getName()), "true");
    assertEquals(metadata.get(MetadataKey.NUM_GROUPS_WARNING_LIMIT_REACHED.getName()), "true");
  }

  @Test
  public void testFinalMetadataBlockOmitsNumGroupsLimitsWhenNotReached() {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(GROUP_BY_SUM);
    queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);

    Map<String, String> metadata = drainFinalMetadata(queryContext);

    assertNull(metadata.get(MetadataKey.NUM_GROUPS_LIMIT_REACHED.getName()));
    assertNull(metadata.get(MetadataKey.NUM_GROUPS_WARNING_LIMIT_REACHED.getName()));
    assertNull(metadata.get(MetadataKey.GROUPS_TRIMMED.getName()));
  }

  /// Runs a streaming combine with a low flush threshold under a [StreamingInstanceResponseOperator], as an MSE
  /// leaf does, and returns the metadata of the instance response.
  private Map<String, String> drainFinalMetadata(QueryContext queryContext) {
    StreamingGroupByCombineOperator combineOperator =
        new StreamingGroupByCombineOperator(buildOperators(queryContext), queryContext, EXECUTOR, 10);
    List<BaseResultsBlock> streamed = new ArrayList<>();
    StreamingInstanceResponseOperator responseOperator =
        new StreamingInstanceResponseOperator(combineOperator, List.of(), List.of(), streamed::add, queryContext);
    InstanceResponseBlock response = responseOperator.nextBlock();
    assertTrue(response.getExceptions().isEmpty(), "Expected no errors but got: " + response.getExceptions());
    assertFalse(streamed.isEmpty(), "Expected the combine to stream data blocks");
    return response.getResponseMetadata();
  }

  /// Runs [CombinePlanNode] with a streamer attached, as an MSE leaf stage does.
  private BaseCombineOperator<?> route(String query, int flushThreshold) {
    QueryContext queryContext = QueryContextConverterUtils.getQueryContext(query);
    queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
    queryContext.setStreamingGroupByFlushThreshold(flushThreshold);
    List<PlanNode> planNodes = new ArrayList<>(NUM_SEGMENTS);
    for (IndexSegment indexSegment : _indexSegments) {
      planNodes.add(PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(indexSegment), queryContext));
    }
    return new CombinePlanNode(planNodes, queryContext, EXECUTOR, block -> { }).run();
  }

  /// With `groupByOffHeap`, every per-segment group-key table and fixed-width result holder lives in direct
  /// memory owned by the block's group key generator. On the streaming path the generator is closed on the
  /// producing worker thread by [StreamingGroupByCombineOperator#detachFromWorkerThreadState], so after a fully
  /// consumed query no direct memory may remain allocated. High-cardinality segments (> the array-based
  /// threshold of 10000 groups) force the map-based tier, which is the one the off-heap mode replaces.
  @Test
  public void testOffHeapStreamingGroupByReleasesDirectMemory()
      throws Exception {
    runOffHeapStreamingAndAssertNoDirectMemoryLeak(false);
  }

  /// The abandonment variant: the consumer stops after the first flushed block, leaving undrained blocks in the
  /// hand-off queue and workers mid-stream. Because raw results are detached (and their generators closed) on
  /// the worker thread *before* hand-off, abandoned queued blocks hold no off-heap state, and the exception
  /// guards in the per-segment operators cover workers interrupted mid-segment — so direct memory must still
  /// return to the baseline after stop().
  @Test
  public void testOffHeapStreamingGroupByReleasesDirectMemoryOnEarlyStop()
      throws Exception {
    runOffHeapStreamingAndAssertNoDirectMemoryLeak(true);
  }

  private void runOffHeapStreamingAndAssertNoDirectMemoryLeak(boolean abandonAfterFirstBlock)
      throws Exception {
    int numSegments = 4;
    int numGroups = 12_000;
    int flushThreshold = 1000;

    File offHeapDir = new File(FileUtils.getTempDirectory(), "StreamingGroupByCombineOperatorTest_offHeap");
    FileUtils.deleteDirectory(offHeapDir);
    List<IndexSegment> segments = new ArrayList<>(numSegments);
    try {
      for (int i = 0; i < numSegments; i++) {
        segments.add(createHighCardinalitySegment(offHeapDir, i, numGroups));
      }
      // Disable pooling so every released buffer is freed immediately and the usage returns to the exact baseline
      OffHeapGroupByBufferPool.setMaxBytesPerThread(0);
      long directBufferBaseline = PinotDataBuffer.getDirectBufferUsage();

      QueryContext queryContext = QueryContextConverterUtils.getQueryContext(
          "SELECT groupColumn, SUM(intColumn) FROM testTable GROUP BY groupColumn LIMIT " + numGroups);
      queryContext.setEndTimeMs(System.currentTimeMillis() + Server.DEFAULT_QUERY_EXECUTOR_TIMEOUT_MS);
      queryContext.setGroupByOffHeap(true);

      List<Operator> operators = new ArrayList<>(numSegments);
      for (IndexSegment segment : segments) {
        operators.add(PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(segment), queryContext).run());
      }
      StreamingGroupByCombineOperator combineOperator =
          new StreamingGroupByCombineOperator(operators, queryContext, EXECUTOR, flushThreshold);

      Map<Integer, Double> groupSums = new HashMap<>();
      combineOperator.start();
      try {
        BaseResultsBlock block = combineOperator.nextBlock();
        while (!(block instanceof MetadataResultsBlock)) {
          assertNull(block.getErrorMessages(), "Expected no errors but got: " + block.getErrorMessages());
          for (Object[] row : ((GroupByResultsBlock) block).getRows()) {
            groupSums.merge((int) row[0], ((Number) row[1]).doubleValue(), Double::sum);
          }
          if (abandonAfterFirstBlock) {
            break;
          }
          block = combineOperator.nextBlock();
        }
      } finally {
        // stop() joins the worker threads, so once it returns every generator close has happened
        combineOperator.stop();
      }

      if (!abandonAfterFirstBlock) {
        assertEquals(groupSums.size(), numGroups, "Wrong number of groups");
        for (int g = 0; g < numGroups; g++) {
          assertEquals(groupSums.get(g), numSegments * (double) (g + 1), 0.001, "Incorrect sum for group " + g);
        }
      }
      assertEquals(PinotDataBuffer.getDirectBufferUsage(), directBufferBaseline,
          "Off-heap group-by state leaked on the streaming path (abandonAfterFirstBlock=" + abandonAfterFirstBlock
              + ")");
    } finally {
      for (IndexSegment segment : segments) {
        segment.destroy();
      }
      FileUtils.deleteDirectory(offHeapDir);
    }
  }

  private List<Operator> buildOperators(QueryContext queryContext) {
    List<Operator> operators = new ArrayList<>(NUM_SEGMENTS);
    for (IndexSegment indexSegment : _indexSegments) {
      PlanNode planNode = PLAN_MAKER.makeSegmentPlanNode(new SegmentContext(indexSegment), queryContext);
      operators.add(planNode.run());
    }
    return operators;
  }

  @AfterClass
  public void tearDown()
      throws IOException {
    for (IndexSegment indexSegment : _indexSegments) {
      indexSegment.destroy();
    }
    FileUtils.deleteDirectory(TEMP_DIR);
  }
}
