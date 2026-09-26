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

package org.apache.pinot.common.utils.config;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.utils.CommonConstants.Broker.OrderByGroupKeysRewriteMode;
import org.apache.pinot.spi.utils.CommonConstants.Server.ExpressionDictFilterMode;
import org.apache.pinot.spi.utils.CommonConstants.Server.SortedSelectionMergeMode;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;


public class QueryOptionsUtilsTest {
  private static final List<String> POSITIVE_INT_KEYS =
      List.of(NUM_REPLICA_GROUPS_TO_QUERY, MAX_EXECUTION_THREADS, NUM_GROUPS_LIMIT, MAX_INITIAL_RESULT_HOLDER_CAPACITY,
          MAX_STREAMING_PENDING_BLOCKS, MAX_ROWS_IN_JOIN, MAX_ROWS_IN_WINDOW, SORTED_SELECTION_MERGE_BLOCK_SIZE);
  private static final List<String> NON_NEGATIVE_INT_KEYS =
      List.of(MULTI_STAGE_LEAF_LIMIT, STREAMING_GROUP_BY_FLUSH_THRESHOLD, STREAMING_DISTINCT_FLUSH_THRESHOLD);
  private static final List<String> UNBOUNDED_INT_KEYS =
      List.of(MIN_SEGMENT_GROUP_TRIM_SIZE, MIN_SERVER_GROUP_TRIM_SIZE, MIN_BROKER_GROUP_TRIM_SIZE,
          GROUP_TRIM_THRESHOLD);
  private static final List<String> INT_KEYS = new ArrayList<>() {{
      addAll(POSITIVE_INT_KEYS);
      addAll(NON_NEGATIVE_INT_KEYS);
      addAll(UNBOUNDED_INT_KEYS);
    }};
  private static final List<String> POSITIVE_LONG_KEYS =
      List.of(TIMEOUT_MS, MAX_SERVER_RESPONSE_SIZE_BYTES, MAX_QUERY_RESPONSE_SIZE_BYTES);

  @Test
  public void shouldParseSortedSelectionMergeMode() {
    assertNull(QueryOptionsUtils.getSortedSelectionMergeMode(Map.of()),
        "An unset mode must stay null so the caller keeps its default");
    assertEquals(QueryOptionsUtils.getSortedSelectionMergeMode(Map.of(SORTED_SELECTION_MERGE_MODE, "on")),
        SortedSelectionMergeMode.ON);
    assertEquals(QueryOptionsUtils.getSortedSelectionMergeMode(Map.of(SORTED_SELECTION_MERGE_MODE, "OFF")),
        SortedSelectionMergeMode.OFF);
    assertEquals(QueryOptionsUtils.getSortedSelectionMergeMode(Map.of(SORTED_SELECTION_MERGE_MODE, " Auto ")),
        SortedSelectionMergeMode.AUTO, "The value must be trimmed and matched case-insensitively");
  }

  @Test
  public void shouldRejectUnknownSortedSelectionMergeMode() {
    try {
      QueryOptionsUtils.getSortedSelectionMergeMode(Map.of(SORTED_SELECTION_MERGE_MODE, "yes"));
      fail("Expected an unknown mode to be rejected rather than silently ignored");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains(SORTED_SELECTION_MERGE_MODE) && e.getMessage().contains("[OFF, ON, AUTO]"),
          "The message must name the option and list the valid values, got: " + e.getMessage());
    }
  }

  @Test
  public void shouldParseSortedSelectionMergeAutoMinSortedRatio() {
    assertNull(QueryOptionsUtils.getSortedSelectionMergeAutoMinSortedRatio(Map.of()));
    assertEquals(
        QueryOptionsUtils.getSortedSelectionMergeAutoMinSortedRatio(
            Map.of(SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO, "0.75")), 0.75);
    // The closed range is meaningful: 0 means "any segment set" and 1 means "every segment must be sorted".
    assertEquals(
        QueryOptionsUtils.getSortedSelectionMergeAutoMinSortedRatio(
            Map.of(SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO, "0")), 0.0);
    assertEquals(
        QueryOptionsUtils.getSortedSelectionMergeAutoMinSortedRatio(
            Map.of(SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO, "1")), 1.0);
    for (String invalid : List.of("-0.1", "1.1", "abc", "NaN")) {
      try {
        QueryOptionsUtils.getSortedSelectionMergeAutoMinSortedRatio(
            Map.of(SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO, invalid));
        fail("Expected the ratio '" + invalid + "' to be rejected");
      } catch (IllegalArgumentException e) {
        assertTrue(e.getMessage().contains(SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO),
            "The message must name the option, got: " + e.getMessage());
      }
    }
  }

  @Test
  public void shouldConvertCaseInsensitiveMapToUseCorrectValues() {
    // Given:
    Map<String, String> configs = Map.of("ENABLENullHandling", "true", "useMULTISTAGEEngine", "false");

    // When:
    Map<String, String> resolved = QueryOptionsUtils.resolveCaseInsensitiveOptions(configs);

    // Then:
    assertEquals(resolved.get(ENABLE_NULL_HANDLING), "true");
    assertEquals(resolved.get(USE_MULTISTAGE_ENGINE), "false");
  }

  @Test
  public void shouldResolveSamplerOptionCaseInsensitively() {
    Map<String, String> resolved = QueryOptionsUtils.resolveCaseInsensitiveOptions(Map.of("SAMPLER", "firstOnly"));

    assertEquals(resolved.get(TABLE_SAMPLER), "firstOnly");
  }

  @Test
  public void materializedViewRewriteDefaultsToEnabled() {
    // Absent option and null map both default to enabled (back-compat with pre-option behavior).
    assertTrue(QueryOptionsUtils.isMaterializedViewRewriteEnabled(null));
    assertTrue(QueryOptionsUtils.isMaterializedViewRewriteEnabled(new HashMap<>()));
    assertTrue(QueryOptionsUtils.isMaterializedViewRewriteEnabled(
        Map.of(ENABLE_MATERIALIZED_VIEW_REWRITE, "true")));
    assertTrue(QueryOptionsUtils.isMaterializedViewRewriteEnabled(
        Map.of(ENABLE_MATERIALIZED_VIEW_REWRITE, "TRUE")));
    // Anything that is not "true" disables (explicit false, case variants, and any non-true value).
    assertFalse(QueryOptionsUtils.isMaterializedViewRewriteEnabled(
        Map.of(ENABLE_MATERIALIZED_VIEW_REWRITE, "false")));
    assertFalse(QueryOptionsUtils.isMaterializedViewRewriteEnabled(
        Map.of(ENABLE_MATERIALIZED_VIEW_REWRITE, "FALSE")));
    assertFalse(QueryOptionsUtils.isMaterializedViewRewriteEnabled(
        Map.of(ENABLE_MATERIALIZED_VIEW_REWRITE, "1")));
  }

  /// Absent, the broker's default applies; a mode in any case is accepted, and anything else is rejected.
  @Test
  public void testOrderByGroupKeysRewriteMode() {
    assertNull(QueryOptionsUtils.getOrderByGroupKeysRewriteMode(null));
    assertNull(QueryOptionsUtils.getOrderByGroupKeysRewriteMode(new HashMap<>()));
    assertEquals(QueryOptionsUtils.getOrderByGroupKeysRewriteMode(Map.of(ORDER_BY_GROUP_KEYS_REWRITE_MODE, "ON")),
        OrderByGroupKeysRewriteMode.ON);
    assertEquals(QueryOptionsUtils.getOrderByGroupKeysRewriteMode(Map.of(ORDER_BY_GROUP_KEYS_REWRITE_MODE, "off")),
        OrderByGroupKeysRewriteMode.OFF);
    assertEquals(QueryOptionsUtils.getOrderByGroupKeysRewriteMode(Map.of(ORDER_BY_GROUP_KEYS_REWRITE_MODE, "Auto")),
        OrderByGroupKeysRewriteMode.AUTO);
    IllegalArgumentException e = expectThrows(IllegalArgumentException.class,
        () -> QueryOptionsUtils.getOrderByGroupKeysRewriteMode(Map.of(ORDER_BY_GROUP_KEYS_REWRITE_MODE, "true")));
    assertEquals(e.getMessage(),
        "Invalid value for orderByGroupKeysRewriteMode: 'true'. Expected one of: [ON, OFF, AUTO]");
  }

  @Test
  public void shouldExtractTableSamplerOption() {
    assertEquals(QueryOptionsUtils.getTableSampler(Map.of(TABLE_SAMPLER, "firstOnly")), "firstOnly");
    assertNull(QueryOptionsUtils.getTableSampler(Map.of()));
    assertNull(QueryOptionsUtils.getTableSampler(null));
  }

  @Test
  public void shouldReadIgnoreMissingSegmentsOption() {
    // Given:
    Map<String, String> optsTrue = Map.of(IGNORE_MISSING_SEGMENTS, "true");
    Map<String, String> optsFalse = Map.of(IGNORE_MISSING_SEGMENTS, "false");
    Map<String, String> optsMissing = Map.of();

    // Then:
    org.testng.Assert.assertTrue(QueryOptionsUtils.isIgnoreMissingSegments(optsTrue));
    org.testng.Assert.assertFalse(QueryOptionsUtils.isIgnoreMissingSegments(optsFalse));
    org.testng.Assert.assertFalse(QueryOptionsUtils.isIgnoreMissingSegments(optsMissing));
  }

  @Test
  public void shouldResolveWindowSortOnSenderOptionOverDefault() {
    assertFalse(QueryOptionsUtils.isWindowSortOnSender(Map.of(), false));
    assertTrue(QueryOptionsUtils.isWindowSortOnSender(Map.of(), true));
    assertTrue(QueryOptionsUtils.isWindowSortOnSender(Map.of(WINDOW_SORT_ON_SENDER, "true"), false));
    assertFalse(QueryOptionsUtils.isWindowSortOnSender(Map.of(WINDOW_SORT_ON_SENDER, "false"), true));
  }

  @Test
  public void shouldReadInPredicatePruningThresholdOption() {
    // Any integer is accepted; a negative value means always attempt IN-predicate pruning
    assertEquals(QueryOptionsUtils.getInPredicatePruningThreshold(Map.of(IN_PREDICATE_PRUNING_THRESHOLD, "20")), 20);
    assertEquals(QueryOptionsUtils.getInPredicatePruningThreshold(Map.of(IN_PREDICATE_PRUNING_THRESHOLD, "-1")), -1);
    assertNull(QueryOptionsUtils.getInPredicatePruningThreshold(Map.of()));
  }

  @Test
  public void shouldReadPartitionPruningPreparationThresholdOption() {
    assertEquals(QueryOptionsUtils.getPartitionPruningPreparationThreshold(
        Map.of(PARTITION_PRUNING_PREPARATION_THRESHOLD, "20")), 20);
    assertEquals(QueryOptionsUtils.getPartitionPruningPreparationThreshold(
        Map.of(PARTITION_PRUNING_PREPARATION_THRESHOLD, "-1")), -1);
    assertNull(QueryOptionsUtils.getPartitionPruningPreparationThreshold(Map.of()));
    assertNull(QueryOptionsUtils.getPartitionPruningPreparationThreshold(null));
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void shouldRejectInvalidInPredicatePruningThreshold() {
    QueryOptionsUtils.getInPredicatePruningThreshold(Map.of(IN_PREDICATE_PRUNING_THRESHOLD, "invalid"));
  }

  @Test
  public void testSkipIndexesParsing() {
    String skipIndexesStr = "col1=inverted,range&col2=sorted";
    Map<String, String> queryOptions = Map.of(SKIP_INDEXES, skipIndexesStr);
    Map<String, Set<FieldConfig.IndexType>> skipIndexes = QueryOptionsUtils.getSkipIndexes(queryOptions);
    assertEquals(skipIndexes.get("col1"), Set.of(FieldConfig.IndexType.RANGE, FieldConfig.IndexType.INVERTED));
    assertEquals(skipIndexes.get("col2"), Set.of(FieldConfig.IndexType.SORTED));
  }

  /// Asserts that spaces around column names and index types are ignored.
  @Test(dataProvider = "skipIndexesWithSpaces")
  public void testSkipIndexesParsingWithSpaces(String skipIndexesStr) {
    Map<String, Set<FieldConfig.IndexType>> skipIndexes =
        QueryOptionsUtils.getSkipIndexes(Map.of(SKIP_INDEXES, skipIndexesStr));
    assertEquals(skipIndexes, Map.of("col1", Set.of(FieldConfig.IndexType.INVERTED, FieldConfig.IndexType.RANGE),
        "col2", Set.of(FieldConfig.IndexType.SORTED)));
  }

  @DataProvider
  public Object[][] skipIndexesWithSpaces() {
    return new Object[][]{
        {"col1=inverted, range&col2=sorted"},
        {"col1=inverted,range& col2=sorted"},
        {" col1 = inverted , range & col2 = sorted "}
    };
  }

  @Test(expectedExceptions = RuntimeException.class)
  public void testSkipIndexesParsingInvalid() {
    String skipIndexesStr = "col1=inverted,range&col2";
    Map<String, String> queryOptions = Map.of(SKIP_INDEXES, skipIndexesStr);
    QueryOptionsUtils.getSkipIndexes(queryOptions);
  }

  @Test
  public void testPlannerRulesParsing() {
    // Rule names are trimmed, and empty names are dropped
    Map<String, String> queryOptions = Map.of(USE_PLANNER_RULES, "SortJoinTranspose, AggregateJoinTransposeExtended, ",
        SKIP_PLANNER_RULES, " FilterIntoJoin ,,FilterAggregateTranspose");
    assertEquals(QueryOptionsUtils.getUsePlannerRules(queryOptions),
        Set.of("SortJoinTranspose", "AggregateJoinTransposeExtended"));
    assertEquals(QueryOptionsUtils.getSkipPlannerRules(queryOptions),
        Set.of("FilterIntoJoin", "FilterAggregateTranspose"));

    assertEquals(QueryOptionsUtils.getUsePlannerRules(Map.of()), Set.of());
    assertEquals(QueryOptionsUtils.getSkipPlannerRules(Map.of()), Set.of());
  }

  @Test
  public void testIntegerSettingParseSuccess() {
    HashMap<String, String> map = new HashMap<>();

    for (String key : INT_KEYS) {
      for (Integer value : new Integer[]{null, 1, 10, Integer.MAX_VALUE}) {
        map.put(key, value != null ? String.valueOf(value) : null);
        assertEquals(getValue(map, key), value);
      }
    }

    for (String key : POSITIVE_LONG_KEYS) {
      for (Long value : new Long[]{null, 1L, 10L, Long.MAX_VALUE}) {
        map.put(key, value != null ? String.valueOf(value) : null);
        assertEquals(getValue(map, key), value);
      }
    }
  }

  @Test
  public void testIntegerSettingParseErrors() {
    for (String key : POSITIVE_INT_KEYS) {
      for (String value : new String[]{"-10000000000", "-2147483648", "-1", "0", "2147483648", "10000000000"}) {
        try {
          getValue(Map.of(key, value), key);
          fail(key);
        } catch (IllegalArgumentException ise) {
          assertEquals(ise.getMessage(), key + " must be a number between 1 and 2^31-1, got: " + value);
        }
      }
    }

    for (String key : NON_NEGATIVE_INT_KEYS) {
      for (String value : new String[]{"-10000000000", "-2147483648", "-1", "2147483648", "10000000000"}) {
        try {
          getValue(Map.of(key, value), key);
          fail();
        } catch (IllegalArgumentException ise) {
          assertEquals(ise.getMessage(), key + " must be a number between 0 and 2^31-1, got: " + value);
        }
      }
    }

    for (String key : UNBOUNDED_INT_KEYS) {
      for (String value : new String[]{"-10000000000", "2147483648", "10000000000"}) {
        try {
          getValue(Map.of(key, value), key);
          fail();
        } catch (IllegalArgumentException ise) {
          assertEquals(ise.getMessage(), key + " must be an integer, got: " + value);
        }
      }
    }

    for (String key : POSITIVE_LONG_KEYS) {
      for (String value : new String[]{
          "-100000000000000000000", "-9223372036854775809", "-1", "0", "9223372036854775808", "100000000000000000000"
      }) {
        try {
          getValue(Map.of(key, value), key);
          fail();
        } catch (IllegalArgumentException ise) {
          assertEquals(ise.getMessage(), key + " must be a number between 1 and 2^63-1, got: " + value);
        }
      }
    }
  }

  @Test
  public void testGetQueryHashWithValue() {
    Map<String, String> queryOptions = Map.of(QUERY_HASH, "abc123def456");
    String actualHash = QueryOptionsUtils.getQueryHash(queryOptions);
    assertEquals(actualHash, "abc123def456");
  }

  @Test
  public void testGetQueryHashWithEmptyString() {
    Map<String, String> queryOptions = Map.of(QUERY_HASH, "");
    String actualHash = QueryOptionsUtils.getQueryHash(queryOptions);
    assertEquals(actualHash, "");
  }

  @Test
  public void testGetQueryHashWithoutValue() {
    Map<String, String> queryOptions = new HashMap<>();
    String actualHash = QueryOptionsUtils.getQueryHash(queryOptions);
    assertEquals(actualHash, "");
  }

  // --- Vector search query option tests ---

  @Test
  public void testVectorNprobeValid() {
    assertEquals(QueryOptionsUtils.getVectorNprobe(Map.of(VECTOR_NPROBE, "8")), Integer.valueOf(8));
    assertEquals(QueryOptionsUtils.getVectorNprobe(Map.of(VECTOR_NPROBE, "1")), Integer.valueOf(1));
    assertEquals(QueryOptionsUtils.getVectorNprobe(Map.of(VECTOR_NPROBE, "128")), Integer.valueOf(128));
  }

  @Test
  public void testSpoolsFeedback() {
    assertFalse(QueryOptionsUtils.isSpoolsFeedback(Map.of()));
    assertTrue(QueryOptionsUtils.isSpoolsFeedback(Map.of(SPOOLS_FEEDBACK, "true")));
    assertTrue(QueryOptionsUtils.isSpoolsFeedback(Map.of(SPOOLS_FEEDBACK, " TRUE ")));
    assertFalse(QueryOptionsUtils.isSpoolsFeedback(Map.of(SPOOLS_FEEDBACK, "false")));
    expectThrows(IllegalArgumentException.class,
        () -> QueryOptionsUtils.isSpoolsFeedback(Map.of(SPOOLS_FEEDBACK, "1")));
    expectThrows(IllegalArgumentException.class,
        () -> QueryOptionsUtils.isSpoolsFeedback(Map.of(SPOOLS_FEEDBACK, "yes")));
  }

  @Test
  public void testVectorNprobeNull() {
    assertNull(QueryOptionsUtils.getVectorNprobe(Map.of()));
    assertNull(QueryOptionsUtils.getVectorNprobe(new HashMap<>()));
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testVectorNprobeZero() {
    QueryOptionsUtils.getVectorNprobe(Map.of(VECTOR_NPROBE, "0"));
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testVectorNprobeNegative() {
    QueryOptionsUtils.getVectorNprobe(Map.of(VECTOR_NPROBE, "-1"));
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testVectorNprobeNonNumeric() {
    QueryOptionsUtils.getVectorNprobe(Map.of(VECTOR_NPROBE, "abc"));
  }

  @Test
  public void testVectorExactRerank() {
    org.testng.Assert.assertTrue(QueryOptionsUtils.isVectorExactRerank(Map.of(VECTOR_EXACT_RERANK, "true")));
    org.testng.Assert.assertFalse(QueryOptionsUtils.isVectorExactRerank(Map.of(VECTOR_EXACT_RERANK, "false")));
    org.testng.Assert.assertFalse(QueryOptionsUtils.isVectorExactRerank(Map.of()));
    assertEquals(QueryOptionsUtils.getVectorExactRerank(Map.of(VECTOR_EXACT_RERANK, "true")), Boolean.TRUE);
    assertEquals(QueryOptionsUtils.getVectorExactRerank(Map.of(VECTOR_EXACT_RERANK, "false")), Boolean.FALSE);
    assertNull(QueryOptionsUtils.getVectorExactRerank(Map.of()));
  }

  @Test
  public void testVectorMaxCandidatesValid() {
    assertEquals(QueryOptionsUtils.getVectorMaxCandidates(Map.of(VECTOR_MAX_CANDIDATES, "100")),
        Integer.valueOf(100));
    assertEquals(QueryOptionsUtils.getVectorMaxCandidates(Map.of(VECTOR_MAX_CANDIDATES, "1")),
        Integer.valueOf(1));
  }

  @Test
  public void testVectorMaxCandidatesNull() {
    assertNull(QueryOptionsUtils.getVectorMaxCandidates(Map.of()));
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testVectorMaxCandidatesZero() {
    QueryOptionsUtils.getVectorMaxCandidates(Map.of(VECTOR_MAX_CANDIDATES, "0"));
  }

  @Test
  public void testVectorNprobeCaseInsensitiveResolution() {
    Map<String, String> opts = Map.of("VECTORNPROBE", "16");
    Map<String, String> resolved = QueryOptionsUtils.resolveCaseInsensitiveOptions(opts);
    assertEquals(QueryOptionsUtils.getVectorNprobe(resolved), Integer.valueOf(16));
  }

  @Test
  public void testInvertedIndexDistinctCostRatioValid() {
    assertEquals(QueryOptionsUtils.getInvertedIndexDistinctCostRatio(
        Map.of(INVERTED_INDEX_DISTINCT_COST_RATIO, "0")), Double.valueOf(0));
    assertEquals(QueryOptionsUtils.getInvertedIndexDistinctCostRatio(
        Map.of(INVERTED_INDEX_DISTINCT_COST_RATIO, "2.5")), Double.valueOf(2.5));
    assertEquals(QueryOptionsUtils.getInvertedIndexDistinctCostRatio(
        Map.of(INVERTED_INDEX_DISTINCT_COST_RATIO, " 3.5 ")), Double.valueOf(3.5));
    assertNull(QueryOptionsUtils.getInvertedIndexDistinctCostRatio(Map.of()));
  }

  @Test
  public void testInvertedIndexDistinctCostRatioRejectsNonFiniteValues() {
    for (String value : new String[]{"NaN", "Infinity", "-Infinity", "-1", "invalid"}) {
      try {
        QueryOptionsUtils.getInvertedIndexDistinctCostRatio(Map.of(INVERTED_INDEX_DISTINCT_COST_RATIO, value));
        fail();
      } catch (IllegalArgumentException e) {
        assertEquals(e.getMessage(),
            INVERTED_INDEX_DISTINCT_COST_RATIO + " must be a non-negative number, got: " + value);
      }
    }
  }

  private static Object getValue(Map<String, String> map, String key) {
    switch (key) {
      // Positive ints
      case NUM_REPLICA_GROUPS_TO_QUERY:
        return QueryOptionsUtils.getNumReplicaGroupsToQuery(map);
      case MAX_EXECUTION_THREADS:
        return QueryOptionsUtils.getMaxExecutionThreads(map);
      case NUM_GROUPS_LIMIT:
        return QueryOptionsUtils.getNumGroupsLimit(map);
      case MAX_INITIAL_RESULT_HOLDER_CAPACITY:
        return QueryOptionsUtils.getMaxInitialResultHolderCapacity(map);
      case MAX_STREAMING_PENDING_BLOCKS:
        return QueryOptionsUtils.getMaxStreamingPendingBlocks(map);
      case MAX_ROWS_IN_JOIN:
        return QueryOptionsUtils.getMaxRowsInJoin(map);
      case MAX_ROWS_IN_WINDOW:
        return QueryOptionsUtils.getMaxRowsInWindow(map);
      case SORTED_SELECTION_MERGE_BLOCK_SIZE:
        return QueryOptionsUtils.getSortedSelectionMergeBlockSize(map);
      // Non-negative ints
      case MULTI_STAGE_LEAF_LIMIT:
        return QueryOptionsUtils.getMultiStageLeafLimit(map);
      case STREAMING_GROUP_BY_FLUSH_THRESHOLD:
        return QueryOptionsUtils.getStreamingGroupByFlushThreshold(map);
      case STREAMING_DISTINCT_FLUSH_THRESHOLD:
        return QueryOptionsUtils.getStreamingDistinctFlushThreshold(map);
      // Unbounded ints
      case MIN_SEGMENT_GROUP_TRIM_SIZE:
        return QueryOptionsUtils.getMinSegmentGroupTrimSize(map);
      case MIN_SERVER_GROUP_TRIM_SIZE:
        return QueryOptionsUtils.getMinServerGroupTrimSize(map);
      case MIN_BROKER_GROUP_TRIM_SIZE:
        return QueryOptionsUtils.getMinBrokerGroupTrimSize(map);
      case GROUP_TRIM_THRESHOLD:
        return QueryOptionsUtils.getGroupTrimThreshold(map);
      // Positive longs
      case TIMEOUT_MS:
        return QueryOptionsUtils.getTimeoutMs(map);
      case MAX_SERVER_RESPONSE_SIZE_BYTES:
        return QueryOptionsUtils.getMaxServerResponseSizeBytes(map);
      case MAX_QUERY_RESPONSE_SIZE_BYTES:
        return QueryOptionsUtils.getMaxQueryResponseSizeBytes(map);
      default:
        throw new IllegalArgumentException("Unexpected key!");
    }
  }

  @Test
  public void testGetLiteModeImplicitLeafStageLimit() {
    Map<String, String> queryOptions = new HashMap<>();

    // Absent → null
    assertNull(QueryOptionsUtils.getLiteModeImplicitLeafStageLimit(queryOptions));

    // Present → parsed value
    queryOptions.put(LITE_MODE_IMPLICIT_LEAF_STAGE_LIMIT, "42");
    assertEquals(QueryOptionsUtils.getLiteModeImplicitLeafStageLimit(queryOptions), Integer.valueOf(42));

    // Zero
    queryOptions.put(LITE_MODE_IMPLICIT_LEAF_STAGE_LIMIT, "0");
    assertEquals(QueryOptionsUtils.getLiteModeImplicitLeafStageLimit(queryOptions), Integer.valueOf(0));
  }

  @Test
  public void testGetSealedInListThreshold() {
    Map<String, String> queryOptions = new HashMap<>();

    // Absent → default
    assertEquals(QueryOptionsUtils.getSealedInListThreshold(queryOptions, 20), 20);

    // Present → parsed value
    queryOptions.put(SEALED_IN_LIST_THRESHOLD, " 100 ");
    assertEquals(QueryOptionsUtils.getSealedInListThreshold(queryOptions, 20), 100);

    // Zero or negative → returned as is, which turns sealing off
    queryOptions.put(SEALED_IN_LIST_THRESHOLD, "0");
    assertEquals(QueryOptionsUtils.getSealedInListThreshold(queryOptions, 20), 0);
    queryOptions.put(SEALED_IN_LIST_THRESHOLD, "-1");
    assertEquals(QueryOptionsUtils.getSealedInListThreshold(queryOptions, 20), -1);

    // Not an integer → error that names the option
    queryOptions.put(SEALED_IN_LIST_THRESHOLD, "twenty");
    IllegalArgumentException e = expectThrows(IllegalArgumentException.class,
        () -> QueryOptionsUtils.getSealedInListThreshold(queryOptions, 20));
    assertTrue(e.getMessage().contains(SEALED_IN_LIST_THRESHOLD), e.getMessage());
  }

  @Test
  public void testGetExpressionDictFilterMode() {
    Map<String, String> queryOptions = new HashMap<>();
    assertNull(QueryOptionsUtils.getExpressionDictFilterMode(queryOptions));
    for (ExpressionDictFilterMode mode : ExpressionDictFilterMode.values()) {
      queryOptions.put(EXPRESSION_DICT_FILTER_MODE, " " + mode.name().toLowerCase() + " ");
      assertEquals(QueryOptionsUtils.getExpressionDictFilterMode(queryOptions), mode);
    }
    queryOptions.put(EXPRESSION_DICT_FILTER_MODE, "true");
    IllegalArgumentException e = expectThrows(IllegalArgumentException.class,
        () -> QueryOptionsUtils.getExpressionDictFilterMode(queryOptions));
    assertTrue(e.getMessage().contains(EXPRESSION_DICT_FILTER_MODE), e.getMessage());
  }

  @Test
  public void testGetExpressionDictSizeThreshold() {
    Map<String, String> queryOptions = new HashMap<>();
    assertNull(QueryOptionsUtils.getExpressionDictSizeThreshold(queryOptions));
    queryOptions.put(EXPRESSION_DICT_SIZE_THRESHOLD, "0");
    assertEquals(QueryOptionsUtils.getExpressionDictSizeThreshold(queryOptions), Integer.valueOf(0));
    queryOptions.put(EXPRESSION_DICT_SIZE_THRESHOLD, "5000");
    assertEquals(QueryOptionsUtils.getExpressionDictSizeThreshold(queryOptions), Integer.valueOf(5000));
    for (String invalid : List.of("-1", "many")) {
      queryOptions.put(EXPRESSION_DICT_SIZE_THRESHOLD, invalid);
      IllegalArgumentException e = expectThrows(IllegalArgumentException.class,
          () -> QueryOptionsUtils.getExpressionDictSizeThreshold(queryOptions));
      assertTrue(e.getMessage().contains(EXPRESSION_DICT_SIZE_THRESHOLD), e.getMessage());
    }
  }
}
