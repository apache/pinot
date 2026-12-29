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
package org.apache.pinot.calcite.rel.hint;

import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.hint.RelHint;


/// `PinotHintOptions` specified the supported hint options by Pinot based a particular type of relation node.
///
/// for each [org.apache.calcite.rel.RelNode] type we support an option hint name.
///
/// for each option hint name there's a corresponding [RelHint] that supported only key-value option stored
/// in [RelHint#kvOptions]
public class PinotHintOptions {
  private PinotHintOptions() {
  }

  public static final String AGGREGATE_HINT_OPTIONS = "aggOptions";
  public static final String JOIN_HINT_OPTIONS = "joinOptions";
  public static final String TABLE_HINT_OPTIONS = "tableOptions";
  public static final String WINDOW_HINT_OPTIONS = "windowOptions";
  public static final String SET_OP_HINT_OPTIONS = "setOpOptions";

  public static class AggregateOptions {
    public static final String IS_PARTITIONED_BY_GROUP_BY_KEYS = "is_partitioned_by_group_by_keys";

    /// Asks the leaf stage to return final results instead of intermediate results for aggregations, and the final
    /// stage to merge the final results. Can be applied to aggregation and group-by queries where the aggregated values
    /// are partitioned across the leaf stage workers, but the group keys (if any) are not. A leaf stage worker
    /// finalizes the OFFLINE and REALTIME parts of a hybrid table separately, so the aggregated values must be
    /// partitioned between them as well. Similar to the `serverReturnFinalResultKeyUnpartitioned` (group-by) and
    /// `serverReturnFinalResult` (aggregation) query options of the single-stage engine.
    public static final String IS_LEAF_RETURN_FINAL_RESULT = "is_leaf_return_final_result";

    public static final String IS_SKIP_LEAF_STAGE_GROUP_BY = "is_skip_leaf_stage_group_by";

    /// Enables trimming of aggregation intermediate results by pushing down order by and limit,
    /// down to leaf stage if possible.
    public static final String IS_ENABLE_GROUP_TRIM = "is_enable_group_trim";

    /// Minimum number of records that MSQE aggregation results, after sorting, should be retained. Non-positive value
    /// disables trimming.
    public static final String MSE_MIN_GROUP_TRIM_SIZE = "mse_min_group_trim_size";

    // TODO: Apply this to leaf stage as well
    /// Throw an exception on reaching num_groups_limit instead of just setting a flag.
    public static final String ERROR_ON_NUM_GROUPS_LIMIT = "error_on_num_groups_limit";

    /// Max number of groups kept by an aggregate in the multi-stage engine, overriding the `numGroupsLimit` query
    /// option and server config. Applies to both the leaf stage (per segment in the single-stage engine) and
    /// intermediate stages.
    public static final String NUM_GROUPS_LIMIT = "num_groups_limit";

    public static final String MAX_INITIAL_RESULT_HOLDER_CAPACITY = "max_initial_result_holder_capacity";
    public static final String MSE_MAX_INITIAL_RESULT_HOLDER_CAPACITY = "mse_max_initial_result_holder_capacity";
  }

  public static class WindowHintOptions {
    /// Max rows allowed to cache the rows in window for further processing.
    public static final String MAX_ROWS_IN_WINDOW = "max_rows_in_window";
    /// Mode when window overflow happens, supported values: THROW or BREAK.
    ///   THROW(default): Break window cache build process, and throw exception, no further WINDOW operation performed.
    ///   BREAK: Break window cache build process, continue to perform WINDOW operation, results might be partial.
    public static final String WINDOW_OVERFLOW_MODE = "window_overflow_mode";

    /// Indicates that the input to the window is already partitioned by the window keys, so we should avoid shuffling
    /// to repartition.
    public static final String IS_PARTITIONED_BY_WINDOW_KEYS = "is_partitioned_by_window_keys";

    @Nullable
    public static Boolean isPartitionedByWindowKeys(Window window) {
      String hint =
          PinotHintStrategyTable.getHintOption(window.getHints(), WINDOW_HINT_OPTIONS, IS_PARTITIONED_BY_WINDOW_KEYS);
      return hint != null ? Boolean.parseBoolean(hint) : null;
    }
  }

  /// Hint options for set operations (UNION / UNION ALL / INTERSECT / EXCEPT).
  public static class SetOpHintOptions {
    /// Forces (or disables) a colocated, pre-partitioned exchange on every input of an INTERSECT, EXCEPT or
    /// distinct UNION, so the inputs are processed in place without a network shuffle. On a UNION ALL only
    /// `'false'` has an effect; see below.
    ///
    /// This is opt-in and honored only by the default (V1) query planner; the V2 physical planner determines
    /// colocation on its own. Like the join hint [JoinHintOptions#IS_COLOCATED_BY_JOIN_KEYS], it trusts the user:
    /// `'true'` forces a pre-partitioned exchange and bypasses the planner's automatic detection, while
    /// `'false'` forces a normal shuffle even when the planner would otherwise detect pre-partitioning. A set
    /// operation matches rows on the entire output row, so forcing `'true'` is only correct when all inputs are
    /// partitioned the same way (same partition function and count) on one or more of the projected columns, so that
    /// rows which are equal across all projected columns are guaranteed to land on the same worker. Forcing it when
    /// that does not hold silently produces wrong results for INTERSECT, EXCEPT and distinct UNION.
    ///
    /// UNION ALL is different: it only concatenates, so it is correct under ANY row-to-worker mapping and never
    /// needs a shuffle. Its inputs always get a local exchange, and `'true'` is therefore a no-op on a UNION ALL.
    /// Only `'false'` changes anything there -- it restores the full-row shuffle. Note that a partitioning assertion
    /// made *above* a UNION ALL (e.g. `aggOptions` on an aggregation over it) is never established by the union's own
    /// exchanges; it must hold on the physical data.
    public static final String IS_COLOCATED_BY_SET_OP_KEYS = "is_colocated_by_set_op_keys";

    /// Reads the hint from a hint list. Unlike [JoinHintOptions#isColocatedByJoinKeys], this takes the hint list
    /// directly because the hint can attach either to the set operation itself or to one of its inputs (see
    /// `PinotSetOpExchangeNodeInsertRule`), and the caller resolves which one applies.
    @Nullable
    public static Boolean isColocatedBySetOpKeys(List<RelHint> hints) {
      String hint = PinotHintStrategyTable.getHintOption(hints, SET_OP_HINT_OPTIONS, IS_COLOCATED_BY_SET_OP_KEYS);
      return hint != null ? Boolean.parseBoolean(hint) : null;
    }
  }

  public static class JoinHintOptions {
    public static final String JOIN_STRATEGY = "join_strategy";
    // "hash" is the default strategy for non-SEMI joins
    public static final String HASH_JOIN_STRATEGY = "hash";
    // "dynamic_broadcast" is the default strategy for SEMI joins
    public static final String DYNAMIC_BROADCAST_JOIN_STRATEGY = "dynamic_broadcast";
    // "lookup" can be used when the right table is a dimension table replicated to all workers
    public static final String LOOKUP_JOIN_STRATEGY = "lookup";

    /// How the rows of each side reach the workers of the join, see [DistributionType].
    ///
    /// The query fails unless the two types bring the rows that can match to the same worker and emit each result row
    /// once. Only `local` is trusted: the planner cannot check that the data is laid out as the join needs it, so a
    /// wrong hint silently returns missing or repeated rows.
    ///
    /// A join without its own `joinOptions` takes those of the nearest enclosing query that has them, including the
    /// SEMI join of an `IN` subquery. A dynamic broadcast join therefore only takes the two types from a hint that
    /// also sets [#JOIN_STRATEGY] to `dynamic_broadcast`. It ignores them unless the left type is `local` or not set,
    /// and the right type is `broadcast` or `local`.
    public static final String LEFT_DISTRIBUTION_TYPE = "left_distribution_type";
    public static final String RIGHT_DISTRIBUTION_TYPE = "right_distribution_type";

    /// Skips the check that the distribution types of the join can produce its rows, so a wrong hint silently returns
    /// missing or repeated rows. A dynamic broadcast join then also takes `hash` and `random` as its right type. This
    /// does not skip the check for a join with a side that holds the same rows of a replicated table on every worker,
    /// nor the check of where the rows of a replicated table go, see [TableHintOptions#IS_REPLICATED].
    public static final String SKIP_DISTRIBUTION_TYPE_VALIDATION = "skip_distribution_type_validation";

    /// Keep consecutive broadcast inner joins in the same stage when the probe rows are already distributed.
    public static final String FUSE_BROADCAST_JOINS = "fuse_broadcast_joins";

    /// Max rows allowed to build the right table hash collection.
    public static final String MAX_ROWS_IN_JOIN = "max_rows_in_join";

    /// Mode when join overflow happens, supported values: THROW or BREAK.
    ///   THROW(default): Break right table build process, and throw exception, no JOIN with left table performed.
    ///   BREAK: Break right table build process, continue to perform JOIN operation, results might be partial.
    public static final String JOIN_OVERFLOW_MODE = "join_overflow_mode";

    /// Indicates that the join operator(s) within a certain selection scope are colocated
    public static final String IS_COLOCATED_BY_JOIN_KEYS = "is_colocated_by_join_keys";

    /// Indicates that the semi join right project should be appended with a distinct
    public static final String APPEND_DISTINCT_TO_SEMI_JOIN_PROJECT = "append_distinct_to_semi_join_project";

    @Nullable
    public static Map<String, String> getJoinHintOptions(Join join) {
      return PinotHintStrategyTable.getHintOptions(join.getHints(), JOIN_HINT_OPTIONS);
    }

    @Nullable
    public static String getJoinStrategyHint(Join join) {
      return PinotHintStrategyTable.getHintOption(join.getHints(), JOIN_HINT_OPTIONS, JOIN_STRATEGY);
    }

    // TODO: Consider adding a Join implementation with join strategy.
    public static boolean useLookupJoinStrategy(Join join) {
      return LOOKUP_JOIN_STRATEGY.equalsIgnoreCase(getJoinStrategyHint(join));
    }

    @Nullable
    public static DistributionType getLeftDistributionType(Map<String, String> joinHintOptions) {
      return DistributionType.fromHint(joinHintOptions.get(LEFT_DISTRIBUTION_TYPE));
    }

    @Nullable
    public static DistributionType getRightDistributionType(Map<String, String> joinHintOptions) {
      return DistributionType.fromHint(joinHintOptions.get(RIGHT_DISTRIBUTION_TYPE));
    }

    public static boolean isSkipDistributionTypeValidation(Map<String, String> joinHintOptions) {
      return Boolean.parseBoolean(joinHintOptions.get(SKIP_DISTRIBUTION_TYPE_VALIDATION));
    }

    @Nullable
    public static Boolean isColocatedByJoinKeys(Join join) {
      String hint = PinotHintStrategyTable.getHintOption(join.getHints(), JOIN_HINT_OPTIONS, IS_COLOCATED_BY_JOIN_KEYS);
      return hint != null ? Boolean.parseBoolean(hint) : null;
    }
  }

  /// Similar to [org.apache.calcite.rel.RelDistribution.Type], it contains the distribution types to be used
  /// to shuffle data.
  public enum DistributionType {
    LOCAL,      // Distribute data locally without ser/de
    HASH,       // Distribute data by hash partitioning
    BROADCAST,  // Distribute data by broadcasting the data to all workers
    RANDOM;     // Distribute data randomly

    public static final String LOCAL_HINT = "local";
    public static final String HASH_HINT = "hash";
    public static final String BROADCAST_HINT = "broadcast";
    public static final String RANDOM_HINT = "random";

    @Nullable
    public static DistributionType fromHint(@Nullable String hint) {
      if (hint == null) {
        return null;
      }
      if (hint.equalsIgnoreCase(LOCAL_HINT)) {
        return LOCAL;
      }
      if (hint.equalsIgnoreCase(HASH_HINT)) {
        return HASH;
      }
      if (hint.equalsIgnoreCase(BROADCAST_HINT)) {
        return BROADCAST;
      }
      if (hint.equalsIgnoreCase(RANDOM_HINT)) {
        return RANDOM;
      }
      throw new IllegalArgumentException("Unsupported distribution type hint: " + hint);
    }
  }

  public static class TableHintOptions {

    /// Indicates the key to partition the table by.
    /// This must be equal to the keyset in `tableIndexConfig.segmentPartitionConfig.columnPartitionMap`.
    public static final String PARTITION_KEY = "partition_key";

    /// The function to use to partition the table.
    /// This must be equal to `functionName` in
    /// `tableIndexConfig.segmentPartitionConfig.columnPartitionMap`.
    public static final String PARTITION_FUNCTION = "partition_function";

    /// The size of each partition.
    /// This must be equal to `numPartition` in
    /// `tableIndexConfig.segmentPartitionConfig.columnPartitionMap`.
    public static final String PARTITION_SIZE = "partition_size";

    /// The number of workers per partition.
    /// How many threads to use in the following stage after partition is joined.
    /// When partition info is set, each partition is processed as a separate query in the leaf stage.
    /// When partition info is not set, we count all data processed in the leaf stage as the same partition.
    public static final String PARTITION_PARALLELISM = "partition_parallelism";

    /// Indicates whether the table is replicated across all workers. When table is replicated across all workers,
    /// we can execute the same query on all workers to achieve broadcast without network shuffle.
    ///
    /// Every worker that scans the table reads all its rows, which gives these rules:
    /// - The rows can only be sent with distribution type `local` into a join that is not a lookup join. Any other use,
    ///   such as returning the rows, would repeat each row once per worker, so it fails the query. The distribution
    ///   type is never inferred from this hint. An `IN` subquery over the table therefore needs
    ///   `joinOptions(join_strategy='dynamic_broadcast', right_distribution_type='local')`.
    /// - The join treats the table like a `broadcast` side, so the other side cannot be whole on every worker too.
    /// - A `GROUP BY` or `DISTINCT` over the table runs whole on each worker, without the
    ///   [AggregateOptions#IS_PARTITIONED_BY_GROUP_BY_KEYS] hint. This does not apply to a hybrid table, or to one that
    ///   an `IN` subquery filters differently on each worker. Each worker computes the groups on its own, so an
    ///   aggregate that is randomized, like `PERCENTILEKLL`, or depends on the order of the rows, like `ARRAY_AGG` or
    ///   `ANY_VALUE`, can differ between workers. A join or filter on such a value can then lose a row or match it more
    ///   than once.
    /// - The result of a filter, `UNNEST`, `GROUP BY` or `DISTINCT` over the table follows the same rules. If an `IN`
    ///   subquery sends different values to each worker, the workers keep different rows, and the join treats the
    ///   result like any other `local` side. A value sent to several workers keeps its rows on each of them.
    public static final String IS_REPLICATED = "is_replicated";

    /// Returns whether the given table hint options declare the table replicated across all workers.
    public static boolean isReplicated(Map<String, String> tableOptions) {
      return Boolean.parseBoolean(tableOptions.get(IS_REPLICATED));
    }
  }
}
