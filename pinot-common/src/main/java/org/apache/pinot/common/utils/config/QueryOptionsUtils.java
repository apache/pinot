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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.spi.config.table.FieldConfig;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.OrderByGroupKeysRewriteMode;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner.JoinOverFlowMode;
import org.apache.pinot.spi.utils.CommonConstants.MultiStageQueryRunner.WindowOverFlowMode;
import org.apache.pinot.spi.utils.CommonConstants.Server.AndRestrictionPushdownMode;
import org.apache.pinot.spi.utils.CommonConstants.Server.ExpressionDictFilterMode;
import org.apache.pinot.spi.utils.CommonConstants.Server.SortedSelectionMergeMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Utils to parse query options.
public class QueryOptionsUtils {
  private QueryOptionsUtils() {
  }

  /// How SQL-supplied query option keys are validated, see
  /// [CommonConstants.Broker#CONFIG_OF_BROKER_QUERY_OPTION_VALIDATION_MODE].
  public enum SqlQueryOptionValidationMode {
    /// Unknown keys are preserved as-is and nothing is logged. Default, and the only mode that
    /// leaves the parsed options identical to what Pinot produced before validation existed.
    NONE,
    /// Unknown keys are preserved, but logged once per distinct key with a typo suggestion.
    WARN,
    /// Unknown keys fail the query with a typo suggestion.
    REJECT
  }

  /// How query options embedded in the SQL text are handled, as opposed to options passed through the request
  /// payload. Shared by the brokers' legacy `OPTION(...)` syntax policy
  /// ([CommonConstants.Broker#CONFIG_OF_BROKER_QUERY_OPTION_LEGACY_SYNTAX_MODE]) and the per-request
  /// [QueryOptionKey#SQL_OPTIONS_MODE].
  public enum SqlOptionsMode {
    /// The options are applied. Default.
    ALLOW,
    /// The options are dropped, except that a DELETE statement carrying any fails, since its options configure it.
    IGNORE,
    /// The statement fails.
    REJECT
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(QueryOptionsUtils.class);

  private static final Map<String, String> CONFIG_RESOLVER;
  private static final RuntimeException CLASS_LOAD_ERROR;

  /// Lower-case keys accepted in SQL `SET`/`OPTION(...)` that are not declared on [QueryOptionKey].
  private static final Set<String> ADDITIONAL_SQL_OPTION_KEYS =
      Set.of(CommonConstants.Broker.Request.TRACE.toLowerCase(), CommonConstants.DATABASE.toLowerCase());

  /// Row-level-security options are injected by the broker after parsing and must never be settable
  /// from user SQL, not even through [#registerSqlQueryOptionKey]. Matched as a lower-case prefix so
  /// case tricks (`RLSFilters-t`) cannot bypass the guard.
  private static final String RLS_FILTERS_PREFIX = CommonConstants.RLS_FILTERS.toLowerCase();

  /// Lower-case option keys registered by plugins via [#registerSqlQueryOptionKey].
  private static final Set<String> REGISTERED_SQL_OPTION_KEYS = ConcurrentHashMap.newKeySet();

  /// Distinct unknown keys already logged in [SqlQueryOptionValidationMode#WARN], so that a
  /// high-QPS client sending one misspelled option cannot flood the broker log.
  private static final Set<String> WARNED_SQL_OPTION_KEYS = ConcurrentHashMap.newKeySet();
  private static final int MAX_WARNED_SQL_OPTION_KEYS = 1000;

  /// Longest key for which a "did you mean" suggestion is computed, to bound the Levenshtein cost.
  private static final int MAX_SUGGESTION_KEY_LENGTH = 64;

  private static volatile SqlQueryOptionValidationMode _sqlQueryOptionValidationMode =
      SqlQueryOptionValidationMode.NONE;
  private static volatile SqlOptionsMode _legacyOptionSyntaxMode = SqlOptionsMode.ALLOW;

  static {
    // this is a bit hacky, but lots of the code depends directly on usage of
    // Map<String, String> (JSON serialization/GRPC code) so we cannot just
    // refactor all code to use a case-insensitive abstraction like PinotConfiguration
    // without a lot of work - additionally, the config constants are string constants
    // instead of enums so there's no good way to iterate over them, but they are
    // public API so we cannot just change them to be an enum
    Map<String, String> configResolver = new HashMap<>();
    Throwable classLoadError = null;

    try {
      for (Field declaredField : QueryOptionKey.class.getDeclaredFields()) {
        if (declaredField.getType().equals(String.class)) {
          int mods = declaredField.getModifiers();
          if (Modifier.isStatic(mods) && Modifier.isFinal(mods)) {
            String config = (String) declaredField.get(null);
            configResolver.put(config.toLowerCase(), config);
          }
        }
      }
    } catch (IllegalAccessException e) {
      // prefer rethrowing this during runtime instead of a ClassNotFoundException
      configResolver = null;
      classLoadError = e;
    }

    CONFIG_RESOLVER = configResolver == null ? null : Map.copyOf(configResolver);
    CLASS_LOAD_ERROR = classLoadError == null ? null
        : new RuntimeException("Failure to build case insensitive mapping.", classLoadError);
  }

  /// Resolves known option keys case-insensitively to their canonical names. Unknown keys are
  /// preserved unchanged, including their key case. Used for every option source: SQL, REST/JSON
  /// `queryOptions` and broker-injected options, none of which reject unknown keys here.
  public static Map<String, String> resolveCaseInsensitiveOptions(Map<String, String> queryOptions) {
    if (CLASS_LOAD_ERROR != null) {
      throw CLASS_LOAD_ERROR;
    }

    Map<String, String> resolved = new HashMap<>();
    for (Map.Entry<String, String> configEntry : queryOptions.entrySet()) {
      String config = CONFIG_RESOLVER.get(configEntry.getKey().toLowerCase());
      if (config != null) {
        resolved.put(config, configEntry.getValue());
      } else {
        resolved.put(configEntry.getKey(), configEntry.getValue());
      }
    }

    return resolved;
  }

  public static SqlQueryOptionValidationMode getSqlQueryOptionValidationMode() {
    return _sqlQueryOptionValidationMode;
  }

  /// Sets the validation mode applied to SQL-supplied query option keys, see
  /// [CommonConstants.Broker#CONFIG_OF_BROKER_QUERY_OPTION_VALIDATION_MODE].
  public static void setSqlQueryOptionValidationMode(SqlQueryOptionValidationMode mode) {
    _sqlQueryOptionValidationMode = mode;
  }

  public static SqlOptionsMode getLegacyOptionSyntaxMode() {
    return _legacyOptionSyntaxMode;
  }

  /// Sets how the legacy `OPTION(...)` query option suffix is handled, see
  /// [CommonConstants.Broker#CONFIG_OF_BROKER_QUERY_OPTION_LEGACY_SYNTAX_MODE].
  public static void setLegacyOptionSyntaxMode(SqlOptionsMode mode) {
    _legacyOptionSyntaxMode = mode;
  }

  /// Returns the per-request [QueryOptionKey#SQL_OPTIONS_MODE], `ALLOW` when absent. Fails with
  /// [QueryErrorCode#QUERY_VALIDATION] when the value is not a [SqlOptionsMode].
  public static SqlOptionsMode getSqlOptionsMode(Map<String, String> queryOptions) {
    String mode = queryOptions.get(QueryOptionKey.SQL_OPTIONS_MODE);
    if (mode == null) {
      return SqlOptionsMode.ALLOW;
    }
    try {
      return SqlOptionsMode.valueOf(mode.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw QueryErrorCode.QUERY_VALIDATION.asException("Invalid value '" + mode + "' for query option '"
          + QueryOptionKey.SQL_OPTIONS_MODE + "', must be one of " + Arrays.toString(SqlOptionsMode.values()));
    }
  }

  /// Registers an option key that [#validateSqlQueryOptions] accepts in addition to the keys
  /// declared on [QueryOptionKey]. Meant for plugins that read custom options off the
  /// `BrokerRequest`; call it from plugin init. Case-insensitive, thread safe and idempotent.
  public static void registerSqlQueryOptionKey(String key) {
    REGISTERED_SQL_OPTION_KEYS.add(key.toLowerCase());
  }

  /// Validates SQL-supplied `SET` / `OPTION(...)` option keys according to the configured
  /// [SqlQueryOptionValidationMode]. Only meant for DQL: DML statements carry free-form task and
  /// filesystem properties, and REST/JSON `queryOptions` are free-form for backward compatibility,
  /// so neither is validated in any mode. Options the broker injects after parsing are never routed
  /// here either.
  ///
  /// Does not modify or copy the map; in the default `NONE` mode it returns immediately, so the
  /// parsed options stay exactly what the parser produced.
  ///
  /// @throws IllegalArgumentException in `REJECT` mode if an unsupported option key is present
  public static void validateSqlQueryOptions(Map<String, String> queryOptions) {
    SqlQueryOptionValidationMode mode = _sqlQueryOptionValidationMode;
    if (mode == SqlQueryOptionValidationMode.NONE || queryOptions.isEmpty()) {
      return;
    }
    if (CLASS_LOAD_ERROR != null) {
      throw CLASS_LOAD_ERROR;
    }
    for (String key : queryOptions.keySet()) {
      String lowerKey = key.toLowerCase();
      if (CONFIG_RESOLVER.containsKey(lowerKey) || ADDITIONAL_SQL_OPTION_KEYS.contains(lowerKey)
          || (REGISTERED_SQL_OPTION_KEYS.contains(lowerKey) && !lowerKey.startsWith(RLS_FILTERS_PREFIX))) {
        continue;
      }
      if (mode == SqlQueryOptionValidationMode.REJECT) {
        throw new IllegalArgumentException(buildUnsupportedOptionMessage(key));
      }
      // ponytail: bounded set, never evicted, so a key seen once is never logged again. Swap for a
      // rate limiter if the set of distinct unknown keys ever needs to be unbounded.
      if (WARNED_SQL_OPTION_KEYS.size() < MAX_WARNED_SQL_OPTION_KEYS && WARNED_SQL_OPTION_KEYS.add(lowerKey)) {
        LOGGER.warn("{} (logged once per distinct key)", buildUnsupportedOptionMessage(key));
      }
    }
  }

  private static String buildUnsupportedOptionMessage(String key) {
    String suggestion = findClosestCanonicalOption(key);
    if (suggestion != null) {
      return "Unsupported query option '" + key + "'. Did you mean '" + suggestion + "'?";
    }
    return "Unsupported query option '" + key + "'";
  }

  /// Only called on the unknown-key path, never while parsing a valid query.
  @Nullable
  private static String findClosestCanonicalOption(String key) {
    if (key.length() > MAX_SUGGESTION_KEY_LENGTH) {
      return null;
    }
    String lower = key.toLowerCase();
    String best = null;
    int bestDist = Integer.MAX_VALUE;
    // CONFIG_RESOLVER is keyed by the lower-case name and valued by the canonical name.
    for (Map.Entry<String, String> entry : CONFIG_RESOLVER.entrySet()) {
      int dist = levenshteinDistance(lower, entry.getKey());
      if (dist < bestDist) {
        bestDist = dist;
        best = entry.getValue();
      }
    }
    if (best == null) {
      return null;
    }
    // Suggest only when reasonably close (pure case variants are not unknown in the first place).
    int threshold = Math.max(2, best.length() / 4);
    return bestDist <= threshold ? best : null;
  }

  private static int levenshteinDistance(String a, String b) {
    int n = a.length();
    int m = b.length();
    if (n == 0) {
      return m;
    }
    if (m == 0) {
      return n;
    }
    int[] prev = new int[m + 1];
    int[] curr = new int[m + 1];
    for (int j = 0; j <= m; j++) {
      prev[j] = j;
    }
    for (int i = 1; i <= n; i++) {
      curr[0] = i;
      char ca = a.charAt(i - 1);
      for (int j = 1; j <= m; j++) {
        int cost = ca == b.charAt(j - 1) ? 0 : 1;
        curr[j] = Math.min(Math.min(curr[j - 1] + 1, prev[j] + 1), prev[j - 1] + cost);
      }
      int[] tmp = prev;
      prev = curr;
      curr = tmp;
    }
    return prev[m];
  }

  @Nullable
  public static String resolveCaseInsensitiveKey(Object property) {
    if (property instanceof String) {
      return CONFIG_RESOLVER.get(((String) property).toLowerCase());
    }
    return null;
  }

  @Nullable
  public static Long getTimeoutMs(Map<String, String> queryOptions) {
    String timeoutMsString = queryOptions.get(QueryOptionKey.TIMEOUT_MS);
    return checkedParseLongPositive(QueryOptionKey.TIMEOUT_MS, timeoutMsString);
  }

  @Nullable
  public static String getTableSampler(@Nullable Map<String, String> queryOptions) {
    if (queryOptions == null || queryOptions.isEmpty()) {
      return null;
    }
    return queryOptions.get(QueryOptionKey.TABLE_SAMPLER);
  }

  @Nullable
  public static Long getExtraPassiveTimeoutMs(Map<String, String> queryOptions) {
    String extraPassiveTimeoutMsString = queryOptions.get(QueryOptionKey.EXTRA_PASSIVE_TIMEOUT_MS);
    return checkedParseLong(QueryOptionKey.EXTRA_PASSIVE_TIMEOUT_MS, extraPassiveTimeoutMsString, 0);
  }

  @Nullable
  public static Long getMaxExecutionTimeMsInDistinct(Map<String, String> queryOptions) {
    String maxExecutionTimeMs = queryOptions.get(QueryOptionKey.MAX_EXECUTION_TIME_MS_IN_DISTINCT);
    return checkedParseLongPositive(QueryOptionKey.MAX_EXECUTION_TIME_MS_IN_DISTINCT, maxExecutionTimeMs);
  }

  @Nullable
  public static Long getMaxServerResponseSizeBytes(Map<String, String> queryOptions) {
    String responseSize = queryOptions.get(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES);
    return checkedParseLongPositive(QueryOptionKey.MAX_SERVER_RESPONSE_SIZE_BYTES, responseSize);
  }

  @Nullable
  public static Long getMaxQueryResponseSizeBytes(Map<String, String> queryOptions) {
    String responseSize = queryOptions.get(QueryOptionKey.MAX_QUERY_RESPONSE_SIZE_BYTES);
    return checkedParseLongPositive(QueryOptionKey.MAX_QUERY_RESPONSE_SIZE_BYTES, responseSize);
  }

  public static boolean isAndScanReorderingEnabled(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.AND_SCAN_REORDERING));
  }

  /// Per-query override of [AndRestrictionPushdownMode], or `null` when the query does not set one, in which case
  /// the server default applies.
  @Nullable
  public static AndRestrictionPushdownMode getAndRestrictionPushdownMode(Map<String, String> queryOptions) {
    String mode = queryOptions.get(QueryOptionKey.AND_RESTRICTION_PUSHDOWN_MODE);
    return mode != null ? parseAndRestrictionPushdownMode(QueryOptionKey.AND_RESTRICTION_PUSHDOWN_MODE, mode) : null;
  }

  /// Parses an [AndRestrictionPushdownMode], naming the offending key and the legal values on failure. The option
  /// reads like a toggle, so `true`/`false` is a likely mistake and the message has to say so.
  public static AndRestrictionPushdownMode parseAndRestrictionPushdownMode(String key, String value) {
    try {
      return AndRestrictionPushdownMode.valueOf(value.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          String.format("Invalid value for %s: '%s'. Expected one of: %s (this option is a mode, not a boolean toggle)",
              key, value, Arrays.toString(AndRestrictionPushdownMode.values())));
    }
  }

  public static boolean isSkipUpsert(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.SKIP_UPSERT));
  }

  /// Query-level IN-pruning threshold override. Negative means always prune.
  @Nullable
  public static Integer getInPredicatePruningThreshold(Map<String, String> queryOptions) {
    return uncheckedParseInt(QueryOptionKey.IN_PREDICATE_PRUNING_THRESHOLD,
        queryOptions.get(QueryOptionKey.IN_PREDICATE_PRUNING_THRESHOLD));
  }

  /// Query-level override for the minimum candidate segments needed to prepare the partition-pruning predicate.
  /// A negative value disables preparation.
  @Nullable
  public static Integer getPartitionPruningPreparationThreshold(@Nullable Map<String, String> queryOptions) {
    return queryOptions != null ? uncheckedParseInt(QueryOptionKey.PARTITION_PRUNING_PREPARATION_THRESHOLD,
        queryOptions.get(QueryOptionKey.PARTITION_PRUNING_PREPARATION_THRESHOLD)) : null;
  }

  /// Returns whether materialized-view rewrite is allowed for this query. Defaults to `true`
  /// (absence ⇒ rewrite allowed) for backward compatibility with the pre-option behavior; the
  /// MV minion executor sets it to `false` so a materialization query is never rewritten back
  /// onto an MV.
  public static boolean isMaterializedViewRewriteEnabled(Map<String, String> queryOptions) {
    if (queryOptions == null) {
      return true;
    }
    String value = queryOptions.get(QueryOptionKey.ENABLE_MATERIALIZED_VIEW_REWRITE);
    return value == null || Boolean.parseBoolean(value);
  }

  /// Returns the query's [QueryOptionKey#ORDER_BY_GROUP_KEYS_REWRITE_MODE], or `null` when the query does not set it,
  /// in which case the broker's default applies.
  @Nullable
  public static OrderByGroupKeysRewriteMode getOrderByGroupKeysRewriteMode(
      @Nullable Map<String, String> queryOptions) {
    String mode = queryOptions != null ? queryOptions.get(QueryOptionKey.ORDER_BY_GROUP_KEYS_REWRITE_MODE) : null;
    if (mode == null) {
      return null;
    }
    return parseOrderByGroupKeysRewriteMode(QueryOptionKey.ORDER_BY_GROUP_KEYS_REWRITE_MODE, mode);
  }

  /// Parses an [OrderByGroupKeysRewriteMode], case-insensitively, naming the query option or broker config `key` and
  /// the legal values on failure.
  public static OrderByGroupKeysRewriteMode parseOrderByGroupKeysRewriteMode(String key, String value) {
    try {
      return OrderByGroupKeysRewriteMode.valueOf(value.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(String.format("Invalid value for %s: '%s'. Expected one of: %s", key, value,
          Arrays.toString(OrderByGroupKeysRewriteMode.values())));
    }
  }

  /// Returns whether ANY_VALUE(expr) is rewritten to take the data type of `expr`. Defaults to `false`.
  public static boolean isInferAnyValueType(@Nullable Map<String, String> queryOptions) {
    return queryOptions != null && Boolean.parseBoolean(queryOptions.get(QueryOptionKey.INFER_ANY_VALUE_TYPE));
  }

  public static boolean isSkipUpsertView(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.SKIP_UPSERT_VIEW));
  }

  public static boolean isSkipUpsertDelete(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.SKIP_UPSERT_DELETE));
  }

  public static boolean isTraceRuleProductions(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.TRACE_RULE_PRODUCTIONS));
  }

  public static long getUpsertViewFreshnessMs(Map<String, String> queryOptions) {
    String freshnessMsString = queryOptions.get(QueryOptionKey.UPSERT_VIEW_FRESHNESS_MS);
    return freshnessMsString != null ? Long.parseLong(freshnessMsString) : -1; //can blow up with NFE
  }

  public static boolean isScanStarTreeNodes(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.SCAN_STAR_TREE_NODES));
  }

  public static boolean isSkipStarTree(Map<String, String> queryOptions) {
    return "false".equalsIgnoreCase(queryOptions.get(QueryOptionKey.USE_STAR_TREE));
  }

  /// When true, use index-based distinct operators when applicable:
  /// [org.apache.pinot.core.operator.query.JsonIndexDistinctOperator] for JSON columns and
  /// [org.apache.pinot.core.operator.query.InvertedIndexDistinctOperator] for dictionary + inverted index
  /// columns. Set via query option useIndexBasedDistinctOperator=true.
  public static boolean isUseIndexBasedDistinctOperator(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.USE_INDEX_BASED_DISTINCT_OPERATOR));
  }

  /// Returns the cost ratio for the inverted-index-based distinct heuristic, or null if not set.
  /// The inverted index path is chosen when dictionaryCardinality \* costRatio <= filteredDocCount.
  /// A cost ratio of 0 forces the inverted index path for any non-empty filter result.
  @Nullable
  public static Double getInvertedIndexDistinctCostRatio(Map<String, String> queryOptions) {
    return checkedParseDoubleNonNegative(QueryOptionKey.INVERTED_INDEX_DISTINCT_COST_RATIO,
        queryOptions.get(QueryOptionKey.INVERTED_INDEX_DISTINCT_COST_RATIO));
  }

  /// When true, [org.apache.pinot.core.operator.query.JsonIndexDistinctOperator] skips its missing-path handling —
  /// does not add a 4-arg default, does not add null, and does not throw `Illegal Json Path`. The distinct set is
  /// purely the values returned by the JSON-index lookup.
  public static boolean isJsonIndexDistinctSkipMissingPath(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.JSON_INDEX_DISTINCT_SKIP_MISSING_PATH));
  }

  public static boolean isSkipScanFilterReorder(Map<String, String> queryOptions) {
    return "false".equalsIgnoreCase(queryOptions.get(QueryOptionKey.USE_SCAN_REORDER_OPTIMIZATION));
  }

  public static boolean isCollectGcStats(Map<String, String> queryOptions) {
    // Disabled by default
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.COLLECT_GC_STATS));
  }

  public static String getQueryHash(Map<String, String> queryOptions) {
    return queryOptions.getOrDefault(QueryOptionKey.QUERY_HASH, CommonConstants.Broker.DEFAULT_QUERY_HASH);
  }

  @Nullable
  public static Map<String, Set<FieldConfig.IndexType>> getSkipIndexes(Map<String, String> queryOptions) {
    // Example config:  skipIndexes='col1=inverted,range&col2=inverted'
    String skipIndexesStr = queryOptions.get(QueryOptionKey.SKIP_INDEXES);
    if (skipIndexesStr == null) {
      return null;
    }

    String[] perColumnIndexSkip = StringUtils.split(skipIndexesStr, '&');
    Map<String, Set<FieldConfig.IndexType>> skipIndexes = new HashMap<>();
    for (String columnConf : perColumnIndexSkip) {
      String[] conf = StringUtils.split(columnConf, '=');
      if (conf.length != 2) {
        throw new RuntimeException("Invalid format for " + QueryOptionKey.SKIP_INDEXES
            + ". Example of valid format: SET skipIndexes='col1=inverted,range&col2=inverted'");
      }
      String columnName = conf[0].trim();
      String[] indexTypes = StringUtils.split(conf[1], ',');

      for (String indexType : indexTypes) {
        skipIndexes.computeIfAbsent(columnName, k -> new HashSet<>())
            .add(FieldConfig.IndexType.valueOf(indexType.trim().toUpperCase(Locale.ROOT)));
      }
    }

    return skipIndexes;
  }

  public static Set<String> getSkipPlannerRules(Map<String, String> queryOptions) {
    // Example config:  skipPlannerRules='FilterIntoJoin,FilterAggregateTranspose'
    return parsePlannerRules(queryOptions.get(QueryOptionKey.SKIP_PLANNER_RULES));
  }

  public static Set<String> getUsePlannerRules(Map<String, String> queryOptions) {
    // Example config:  usePlannerRules='SortJoinTranspose, AggregateJoinTransposeExtended'
    return parsePlannerRules(queryOptions.get(QueryOptionKey.USE_PLANNER_RULES));
  }

  /// Parses a comma-separated list of planner rule names. Each name is trimmed, and empty names are dropped.
  private static Set<String> parsePlannerRules(@Nullable String plannerRules) {
    if (plannerRules == null) {
      return Set.of();
    }
    return Arrays.stream(StringUtils.split(plannerRules, ','))
        .map(String::trim)
        .filter(ruleName -> !ruleName.isEmpty())
        .collect(Collectors.toSet());
  }

  /// Returns the per-query override of the approximate-function rewrite, or `null` if the query does not set one, in
  /// which case the table config and then the cluster/broker default decide.
  @Nullable
  public static Boolean isUseApproximateFunction(Map<String, String> queryOptions) {
    return checkedParseBooleanNullable(QueryOptionKey.USE_APPROXIMATE_FUNCTION,
        queryOptions.get(QueryOptionKey.USE_APPROXIMATE_FUNCTION));
  }

  @Nullable
  public static Boolean isUseFixedReplica(Map<String, String> queryOptions) {
    String useFixedReplica = queryOptions.get(CommonConstants.Broker.Request.QueryOptionKey.USE_FIXED_REPLICA);
    return useFixedReplica != null ? Boolean.parseBoolean(useFixedReplica) : null;
  }

  @Nullable
  public static Integer getNumReplicaGroupsToQuery(Map<String, String> queryOptions) {
    String numReplicaGroupsToQuery = queryOptions.get(QueryOptionKey.NUM_REPLICA_GROUPS_TO_QUERY);
    return checkedParseIntPositive(QueryOptionKey.NUM_REPLICA_GROUPS_TO_QUERY, numReplicaGroupsToQuery);
  }

  public static List<Integer> getOrderedPreferredPools(Map<String, String> queryOptions) {
    String orderedPreferredPools = queryOptions.get(QueryOptionKey.ORDERED_PREFERRED_POOLS);
    if (StringUtils.isEmpty(orderedPreferredPools)) {
      return List.of();
    }
    // cannot use comma as the delimiter of pool list
    // because query option use comma as the delimiter of different options
    String[] pools = orderedPreferredPools.split("\\|");
    List<Integer> preferredPools = new ArrayList<>(pools.length);
    for (String pool : pools) {
      preferredPools.add(Integer.parseInt(pool.trim()));
    }
    return preferredPools;
  }

  public static boolean isExplainPlanVerbose(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.EXPLAIN_PLAN_VERBOSE));
  }

  public static boolean isUseMultistageEngine(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.USE_MULTISTAGE_ENGINE));
  }

  public static boolean isGetCursor(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.GET_CURSOR));
  }

  public static Integer getCursorNumRows(Map<String, String> queryOptions) {
    String cursorNumRows = queryOptions.get(QueryOptionKey.CURSOR_NUM_ROWS);
    return checkedParseIntPositive(QueryOptionKey.CURSOR_NUM_ROWS, cursorNumRows);
  }

  public static Optional<Boolean> isExplainAskingServers(Map<String, String> queryOptions) {
    String value = queryOptions.get(QueryOptionKey.EXPLAIN_ASKING_SERVERS);
    if (value == null) {
      return Optional.empty();
    }
    return Optional.of(Boolean.parseBoolean(value));
  }

  @Nullable
  public static Integer getMaxExecutionThreads(Map<String, String> queryOptions) {
    String maxExecutionThreadsString = queryOptions.get(QueryOptionKey.MAX_EXECUTION_THREADS);
    return checkedParseIntPositive(QueryOptionKey.MAX_EXECUTION_THREADS, maxExecutionThreadsString);
  }

  @Nullable
  public static Integer getMinSegmentGroupTrimSize(Map<String, String> queryOptions) {
    String minSegmentGroupTrimSizeString = queryOptions.get(QueryOptionKey.MIN_SEGMENT_GROUP_TRIM_SIZE);
    // NOTE: Non-positive value means turning off the segment level trim
    return uncheckedParseInt(QueryOptionKey.MIN_SEGMENT_GROUP_TRIM_SIZE, minSegmentGroupTrimSizeString);
  }

  @Nullable
  public static Integer getMinServerGroupTrimSize(Map<String, String> queryOptions) {
    String minServerGroupTrimSizeString = queryOptions.get(QueryOptionKey.MIN_SERVER_GROUP_TRIM_SIZE);
    // NOTE: Non-positive value means turning off the segment level trim
    return uncheckedParseInt(QueryOptionKey.MIN_SERVER_GROUP_TRIM_SIZE, minServerGroupTrimSizeString);
  }

  /// Maximum estimated base-group count for which grouping-set base aggregation is used; `null` lets the
  /// caller fall back to its default (`numGroupsLimit`). Must be a positive integer when set.
  @Nullable
  public static Integer getGroupingSetsBaseAggregationMaxGroups(Map<String, String> queryOptions) {
    String value = queryOptions.get(QueryOptionKey.GROUPING_SETS_BASE_AGGREGATION_MAX_GROUPS);
    return checkedParseIntPositive(QueryOptionKey.GROUPING_SETS_BASE_AGGREGATION_MAX_GROUPS, value);
  }

  @Nullable
  public static Integer getGroupingSetsMinServerTrimSize(Map<String, String> queryOptions) {
    String groupingSetsMinServerTrimSizeString =
        queryOptions.get(QueryOptionKey.GROUPING_SETS_MIN_SERVER_TRIM_SIZE);
    // NOTE: Non-positive value means turning off the per-set server trim for grouping-set base aggregation
    return uncheckedParseInt(QueryOptionKey.GROUPING_SETS_MIN_SERVER_TRIM_SIZE, groupingSetsMinServerTrimSizeString);
  }

  @Nullable
  public static Integer getMinBrokerGroupTrimSize(Map<String, String> queryOptions) {
    String minBrokerGroupTrimSizeString = queryOptions.get(QueryOptionKey.MIN_BROKER_GROUP_TRIM_SIZE);
    // NOTE: Non-positive value means turning off the broker level trim
    return uncheckedParseInt(QueryOptionKey.MIN_BROKER_GROUP_TRIM_SIZE, minBrokerGroupTrimSizeString);
  }

  @Nullable
  public static Integer getMSEMinGroupTrimSize(Map<String, String> queryOptions) {
    String mseMinGroupTrimSizeString = queryOptions.get(QueryOptionKey.MSE_MIN_GROUP_TRIM_SIZE);
    // NOTE: Non-positive value means turning off the intermediate stage trim
    return uncheckedParseInt(QueryOptionKey.MSE_MIN_GROUP_TRIM_SIZE, mseMinGroupTrimSizeString);
  }

  @Nullable
  public static Integer getGroupTrimThreshold(Map<String, String> queryOptions) {
    String groupByTrimThreshold = queryOptions.get(QueryOptionKey.GROUP_TRIM_THRESHOLD);
    // NOTE: Non-positive value means turning off the on-the-fly trim before all groups are added
    return uncheckedParseInt(QueryOptionKey.GROUP_TRIM_THRESHOLD, groupByTrimThreshold);
  }

  @Nullable
  public static Integer getNumThreadsExtractFinalResult(Map<String, String> queryOptions) {
    String numThreadsExtractFinalResultString = queryOptions.get(QueryOptionKey.NUM_THREADS_EXTRACT_FINAL_RESULT);
    return checkedParseInt(QueryOptionKey.NUM_THREADS_EXTRACT_FINAL_RESULT, numThreadsExtractFinalResultString, 1);
  }

  @Nullable
  public static Integer getChunkSizeExtractFinalResult(Map<String, String> queryOptions) {
    String chunkSizeExtractFinalResultString =
        queryOptions.get(QueryOptionKey.CHUNK_SIZE_EXTRACT_FINAL_RESULT);
    return checkedParseInt(QueryOptionKey.CHUNK_SIZE_EXTRACT_FINAL_RESULT, chunkSizeExtractFinalResultString, 1);
  }

  @Nullable
  public static Integer getStreamingGroupByFlushThreshold(Map<String, String> queryOptions) {
    String value = queryOptions.get(QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD);
    return checkedParseIntNonNegative(QueryOptionKey.STREAMING_GROUP_BY_FLUSH_THRESHOLD, value);
  }

  @Nullable
  public static Integer getStreamingDistinctFlushThreshold(Map<String, String> queryOptions) {
    String value = queryOptions.get(QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD);
    return checkedParseIntNonNegative(QueryOptionKey.STREAMING_DISTINCT_FLUSH_THRESHOLD, value);
  }

  /// Returns the streaming selection ORDER BY merge mode, or null if not set. Accepts the enum constant names in
  /// any case (`on` / `off` / `auto`).
  @Nullable
  public static SortedSelectionMergeMode getSortedSelectionMergeMode(Map<String, String> queryOptions) {
    String value = queryOptions.get(QueryOptionKey.SORTED_SELECTION_MERGE_MODE);
    if (value == null) {
      return null;
    }
    try {
      return SortedSelectionMergeMode.valueOf(value.trim().toUpperCase());
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          String.format("%s must be one of %s, got: %s", QueryOptionKey.SORTED_SELECTION_MERGE_MODE,
              Arrays.toString(SortedSelectionMergeMode.values()), value));
    }
  }

  /// Returns the minimum sorted-segment fraction for [SortedSelectionMergeMode#AUTO], or null if not set.
  @Nullable
  public static Double getSortedSelectionMergeAutoMinSortedRatio(Map<String, String> queryOptions) {
    return checkedParseRatio(QueryOptionKey.SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO,
        queryOptions.get(QueryOptionKey.SORTED_SELECTION_MERGE_AUTO_MIN_SORTED_RATIO));
  }

  @Nullable
  public static Integer getSortedSelectionMergeBlockSize(Map<String, String> queryOptions) {
    String value = queryOptions.get(QueryOptionKey.SORTED_SELECTION_MERGE_BLOCK_SIZE);
    return checkedParseIntPositive(QueryOptionKey.SORTED_SELECTION_MERGE_BLOCK_SIZE, value);
  }

  public static boolean isNullHandlingEnabled(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.ENABLE_NULL_HANDLING));
  }

  public static boolean isServerReturnFinalResult(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.SERVER_RETURN_FINAL_RESULT));
  }

  public static boolean isServerReturnFinalResultKeyUnpartitioned(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.SERVER_RETURN_FINAL_RESULT_KEY_UNPARTITIONED));
  }

  public static boolean isFilteredAggregationsSkipEmptyGroups(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.FILTERED_AGGREGATIONS_SKIP_EMPTY_GROUPS));
  }

  @Nullable
  public static Integer getMultiStageLeafLimit(Map<String, String> queryOptions) {
    String maxLeafLimitStr = queryOptions.get(QueryOptionKey.MULTI_STAGE_LEAF_LIMIT);
    return checkedParseIntNonNegative(QueryOptionKey.MULTI_STAGE_LEAF_LIMIT, maxLeafLimitStr);
  }

  public static boolean getErrorOnNumGroupsLimit(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.ERROR_ON_NUM_GROUPS_LIMIT));
  }

  @Nullable
  public static Integer getNumGroupsLimit(Map<String, String> queryOptions) {
    String maxNumGroupLimit = queryOptions.get(QueryOptionKey.NUM_GROUPS_LIMIT);
    return checkedParseIntPositive(QueryOptionKey.NUM_GROUPS_LIMIT, maxNumGroupLimit);
  }

  public static Integer getNumGroupsWarningLimit(Map<String, String> queryOptions) {
    String numGroupsWarningLimit = queryOptions.get(QueryOptionKey.NUM_GROUPS_WARNING_LIMIT);
    return checkedParseIntPositive(QueryOptionKey.NUM_GROUPS_WARNING_LIMIT, numGroupsWarningLimit);
  }

  @Nullable
  public static Integer getMaxInitialResultHolderCapacity(Map<String, String> queryOptions) {
    String maxInitialResultHolderCapacity = queryOptions.get(QueryOptionKey.MAX_INITIAL_RESULT_HOLDER_CAPACITY);
    return checkedParseIntPositive(QueryOptionKey.MAX_INITIAL_RESULT_HOLDER_CAPACITY, maxInitialResultHolderCapacity);
  }

  public static boolean optimizeMaxInitialResultHolderCapacityEnabled(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.OPTIMIZE_MAX_INITIAL_RESULT_HOLDER_CAPACITY));
  }

  @Nullable
  public static Integer getMSEMaxInitialResultHolderCapacity(Map<String, String> queryOptions) {
    String maxInitialCapacity = queryOptions.get(QueryOptionKey.MSE_MAX_INITIAL_RESULT_HOLDER_CAPACITY);
    return checkedParseIntPositive(QueryOptionKey.MSE_MAX_INITIAL_RESULT_HOLDER_CAPACITY, maxInitialCapacity);
  }

  @Nullable
  public static Integer getMinInitialIndexedTableCapacity(Map<String, String> queryOptions) {
    String minInitialIndexedTableCapacity = queryOptions.get(QueryOptionKey.MIN_INITIAL_INDEXED_TABLE_CAPACITY);
    return checkedParseIntPositive(QueryOptionKey.MIN_INITIAL_INDEXED_TABLE_CAPACITY, minInitialIndexedTableCapacity);
  }

  public static boolean shouldDropResults(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(CommonConstants.Broker.Request.QueryOptionKey.DROP_RESULTS));
  }

  @Nullable
  public static Integer getSortAggregateLimitThreshold(Map<String, String> queryOptions) {
    String sortAggregateLimitThreshold = queryOptions.get(QueryOptionKey.SORT_AGGREGATE_LIMIT_THRESHOLD);
    return checkedParseIntPositive(QueryOptionKey.SORT_AGGREGATE_LIMIT_THRESHOLD, sortAggregateLimitThreshold);
  }

  @Nullable
  public static Integer getSortAggregateSequentialCombineNumSegmentsThreshold(Map<String, String> queryOptions) {
    String sortAggregateSingleThreadedNumSegmentsThreshold =
        queryOptions.get(QueryOptionKey.SORT_AGGREGATE_SINGLE_THREADED_NUM_SEGMENTS_THRESHOLD);
    return checkedParseIntPositive(QueryOptionKey.SORT_AGGREGATE_SINGLE_THREADED_NUM_SEGMENTS_THRESHOLD,
        sortAggregateSingleThreadedNumSegmentsThreshold);
  }

  @Nullable
  public static Integer getMaxStreamingPendingBlocks(Map<String, String> queryOptions) {
    String maxStreamingPendingBlocks = queryOptions.get(QueryOptionKey.MAX_STREAMING_PENDING_BLOCKS);
    return checkedParseIntPositive(QueryOptionKey.MAX_STREAMING_PENDING_BLOCKS, maxStreamingPendingBlocks);
  }

  @Nullable
  public static Integer getMaxRowsInJoin(Map<String, String> queryOptions) {
    String maxRowsInJoin = queryOptions.get(QueryOptionKey.MAX_ROWS_IN_JOIN);
    return checkedParseIntPositive(QueryOptionKey.MAX_ROWS_IN_JOIN, maxRowsInJoin);
  }

  @Nullable
  public static Integer getMaxRowsInDistinct(Map<String, String> queryOptions) {
    String maxRowsInDistinct = queryOptions.get(QueryOptionKey.MAX_ROWS_IN_DISTINCT);
    return checkedParseIntPositive(QueryOptionKey.MAX_ROWS_IN_DISTINCT, maxRowsInDistinct);
  }

  @Nullable
  public static Integer getMaxRowsWithoutChangeInDistinct(Map<String, String> queryOptions) {
    String maxRowsWithoutChange =
        queryOptions.get(QueryOptionKey.MAX_ROWS_WITHOUT_CHANGE_IN_DISTINCT);
    return checkedParseIntPositive(QueryOptionKey.MAX_ROWS_WITHOUT_CHANGE_IN_DISTINCT, maxRowsWithoutChange);
  }

  @Nullable
  public static JoinOverFlowMode getJoinOverflowMode(Map<String, String> queryOptions) {
    String joinOverflowModeStr = queryOptions.get(QueryOptionKey.JOIN_OVERFLOW_MODE);
    return joinOverflowModeStr != null ? JoinOverFlowMode.valueOf(joinOverflowModeStr) : null;
  }

  @Nullable
  public static Integer getMaxRowsInWindow(Map<String, String> queryOptions) {
    String maxRowsInWindow = queryOptions.get(QueryOptionKey.MAX_ROWS_IN_WINDOW);
    return checkedParseIntPositive(QueryOptionKey.MAX_ROWS_IN_WINDOW, maxRowsInWindow);
  }

  @Nullable
  public static Integer getMaxRowsInMatchPartition(Map<String, String> queryOptions) {
    String maxRowsInMatchPartition = queryOptions.get(QueryOptionKey.MAX_ROWS_IN_MATCH_PARTITION);
    return checkedParseIntPositive(QueryOptionKey.MAX_ROWS_IN_MATCH_PARTITION, maxRowsInMatchPartition);
  }

  @Nullable
  public static Long getMaxStepsPerMatchAttempt(Map<String, String> queryOptions) {
    String maxStepsPerMatchAttempt = queryOptions.get(QueryOptionKey.MAX_STEPS_PER_MATCH_ATTEMPT);
    return checkedParseLongPositive(QueryOptionKey.MAX_STEPS_PER_MATCH_ATTEMPT, maxStepsPerMatchAttempt);
  }

  @Nullable
  public static WindowOverFlowMode getWindowOverflowMode(Map<String, String> queryOptions) {
    String windowOverflowModeStr = queryOptions.get(QueryOptionKey.WINDOW_OVERFLOW_MODE);
    return windowOverflowModeStr != null ? WindowOverFlowMode.valueOf(windowOverflowModeStr) : null;
  }

  public static boolean isSkipUnavailableServers(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.SKIP_UNAVAILABLE_SERVERS));
  }

  public static boolean isIgnoreMissingSegments(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.IGNORE_MISSING_SEGMENTS));
  }

  public static boolean isSecondaryWorkload(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.IS_SECONDARY_WORKLOAD));
  }

  public static boolean isAccurateGroupByWithoutOrderBy(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.ACCURATE_GROUP_BY_WITHOUT_ORDER_BY));
  }

  public static boolean isUseMSEToFillEmptySchema(Map<String, String> queryOptions, boolean defaultValue) {
    String useMSEToFillEmptySchema = queryOptions.get(QueryOptionKey.USE_MSE_TO_FILL_EMPTY_RESPONSE_SCHEMA);
    return useMSEToFillEmptySchema != null ? Boolean.parseBoolean(useMSEToFillEmptySchema) : defaultValue;
  }

  public static boolean isInferInvalidSegmentPartition(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.INFER_INVALID_SEGMENT_PARTITION));
  }

  public static boolean isInferRealtimeSegmentPartition(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.INFER_REALTIME_SEGMENT_PARTITION));
  }

  public static boolean isUseLeafServerForIntermediateStage(Map<String, String> queryOptions, boolean defaultValue) {
    String option = queryOptions.get(QueryOptionKey.USE_LEAF_SERVER_FOR_INTERMEDIATE_STAGE);
    return option != null ? Boolean.parseBoolean(option) : defaultValue;
  }

  public static boolean isUsePhysicalOptimizer(Map<String, String> queryOptions, boolean defaultValue) {
    String option = queryOptions.get(QueryOptionKey.USE_PHYSICAL_OPTIMIZER);
    return option != null ? Boolean.parseBoolean(option) : defaultValue;
  }

  /// Reads the `streamStats` query option that opts a single query into the `SubmitWithStream`
  /// dispatch path. See [QueryOptionKey#STREAM_STATS].
  public static boolean isStreamStats(Map<String, String> queryOptions, boolean defaultValue) {
    String option = queryOptions.get(QueryOptionKey.STREAM_STATS);
    return option != null ? Boolean.parseBoolean(option) : defaultValue;
  }

  public static boolean isMultiClusterRoutingEnabled(Map<String, String> queryOptions, boolean defaultValue) {
    String option = queryOptions.get(QueryOptionKey.ENABLE_MULTI_CLUSTER_ROUTING);
    return option != null ? Boolean.parseBoolean(option) : defaultValue;
  }

  public static boolean isUseLiteMode(Map<String, String> queryOptions, boolean defaultValue) {
    String option = queryOptions.get(QueryOptionKey.USE_LITE_MODE);
    return option != null ? Boolean.parseBoolean(option) : defaultValue;
  }

  public static boolean isUseBrokerPruning(Map<String, String> queryOptions, boolean defaultValue) {
    String option = queryOptions.get(QueryOptionKey.USE_BROKER_PRUNING);
    return option != null ? Boolean.parseBoolean(option) : defaultValue;
  }

  public static boolean isRunInBroker(Map<String, String> queryOptions, boolean defaultValue) {
    String option = queryOptions.get(QueryOptionKey.RUN_IN_BROKER);
    return option != null ? Boolean.parseBoolean(option) : defaultValue;
  }

  public static Integer getLiteModeLeafStageLimit(Map<String, String> queryOptions, int defaultValue) {
    String option = queryOptions.get(QueryOptionKey.LITE_MODE_LEAF_STAGE_LIMIT);
    return option != null ? checkedParseIntPositive(QueryOptionKey.LITE_MODE_LEAF_STAGE_LIMIT, option) : defaultValue;
  }

  public static Integer getLiteModeLeafStageFanOutAdjustedLimit(Map<String, String> queryOptions, int defaultValue) {
    String option = queryOptions.get(QueryOptionKey.LITE_MODE_LEAF_STAGE_FANOUT_ADJUSTED_LIMIT);
    return option != null ? checkedParseIntPositive(QueryOptionKey.LITE_MODE_LEAF_STAGE_FANOUT_ADJUSTED_LIMIT, option)
        : defaultValue;
  }

  @Nullable
  public static Integer getLiteModeImplicitLeafStageLimit(Map<String, String> queryOptions) {
    String val = queryOptions.get(QueryOptionKey.LITE_MODE_IMPLICIT_LEAF_STAGE_LIMIT);
    return val != null ? Integer.parseInt(val) : null;
  }

  @Nullable
  private static Integer uncheckedParseInt(String optionName, @Nullable String optionValue) {
    if (optionValue == null) {
      return null;
    }
    try {
      return Integer.parseInt(optionValue);
    } catch (NumberFormatException nfe) {
      throw new IllegalArgumentException(String.format("%s must be an integer, got: %s", optionName, optionValue));
    }
  }

  @Nullable
  private static Integer checkedParseIntPositive(String optionName, @Nullable String optionValue) {
    return checkedParseInt(optionName, optionValue, 1);
  }

  @Nullable
  private static Integer checkedParseIntNonNegative(String optionName, @Nullable String optionValue) {
    return checkedParseInt(optionName, optionValue, 0);
  }

  @Nullable
  private static Integer checkedParseInt(String optionName, @Nullable String optionValue, int minValue) {
    if (optionValue == null) {
      return null;
    }
    int value;
    try {
      value = Integer.parseInt(optionValue);
    } catch (NumberFormatException nfe) {
      throw intParseException(optionName, optionValue, minValue);
    }
    if (value < minValue) {
      throw intParseException(optionName, optionValue, minValue);
    }
    return value;
  }

  private static IllegalArgumentException intParseException(String optionName, String optionValue, int minValue) {
    return new IllegalArgumentException(
        String.format("%s must be a number between %d and 2^31-1, got: %s", optionName, minValue, optionValue));
  }

  @Nullable
  private static Double checkedParseDoublePositive(String optionName, @Nullable String optionValue) {
    if (optionValue == null) {
      return null;
    }
    double value;
    try {
      value = Double.parseDouble(optionValue.trim());
    } catch (NumberFormatException nfe) {
      throw new IllegalArgumentException(
          String.format("%s must be a positive number, got: %s", optionName, optionValue));
    }
    if (!Double.isFinite(value) || value <= 0) {
      throw new IllegalArgumentException(
          String.format("%s must be a positive number, got: %s", optionName, optionValue));
    }
    return value;
  }

  @Nullable
  private static Double checkedParseDoubleNonNegative(String optionName, @Nullable String optionValue) {
    if (optionValue == null) {
      return null;
    }
    double value;
    try {
      value = Double.parseDouble(optionValue.trim());
    } catch (NumberFormatException nfe) {
      throw new IllegalArgumentException(
          String.format("%s must be a non-negative number, got: %s", optionName, optionValue));
    }
    if (!Double.isFinite(value) || value < 0) {
      throw new IllegalArgumentException(
          String.format("%s must be a non-negative number, got: %s", optionName, optionValue));
    }
    return value;
  }

  /// Parses a fraction in the closed range [0, 1].
  @Nullable
  private static Double checkedParseRatio(String optionName, @Nullable String optionValue) {
    if (optionValue == null) {
      return null;
    }
    double value;
    try {
      value = Double.parseDouble(optionValue.trim());
    } catch (NumberFormatException nfe) {
      throw ratioParseException(optionName, optionValue);
    }
    if (!Double.isFinite(value) || value < 0 || value > 1) {
      throw ratioParseException(optionName, optionValue);
    }
    return value;
  }

  private static IllegalArgumentException ratioParseException(String optionName, String optionValue) {
    return new IllegalArgumentException(
        String.format("%s must be a number between 0 and 1, got: %s", optionName, optionValue));
  }

  @Nullable
  private static Long checkedParseLongPositive(String optionName, @Nullable String optionValue) {
    return checkedParseLong(optionName, optionValue, 1);
  }

  @Nullable
  private static Long checkedParseLong(String optionName, @Nullable String optionValue, long minValue) {
    if (optionValue == null) {
      return null;
    }
    long value;
    try {
      value = Long.parseLong(optionValue);
    } catch (NumberFormatException nfe) {
      throw longParseException(optionName, optionValue, minValue);
    }
    if (value < minValue) {
      throw longParseException(optionName, optionValue, minValue);
    }
    return value;
  }

  private static IllegalArgumentException longParseException(String optionName, @Nullable String optionValue,
      long minValue) {
    return new IllegalArgumentException(
        String.format("%s must be a number between %d and 2^63-1, got: %s", optionName, minValue, optionValue));
  }

  public static String getWorkloadName(Map<String, String> queryOptions) {
    return queryOptions.getOrDefault(QueryOptionKey.WORKLOAD_NAME, CommonConstants.Accounting.DEFAULT_WORKLOAD_NAME);
  }

  public static boolean isReverseOrderAllowed(Map<String, String> queryOptions) {
    String value = queryOptions.get(QueryOptionKey.ALLOW_REVERSE_ORDER);
    if (value == null) {
      return QueryOptionKey.DEFAULT_ALLOW_REVERSE_ORDER;
    }
    return Boolean.parseBoolean(value);
  }

  /// When evaluating REGEXP_LIKE predicate on a dictionary encoded column:
  /// - If dictionary size is smaller than this threshold, scan the dictionary to get the matching dictionary ids
  ///   first, where inverted index can be applied if exists
  /// - Otherwise, read dictionary while scanning the forward index, cache the matching/unmatching dictionary ids
  ///   during the scan
  @Nullable
  public static Integer getRegexDictSizeThreshold(Map<String, String> queryOptions) {
    String regexDictSizeThreshold = queryOptions.get(QueryOptionKey.REGEX_DICT_SIZE_THRESHOLD);
    return uncheckedParseInt(QueryOptionKey.REGEX_DICT_SIZE_THRESHOLD, regexDictSizeThreshold);
  }

  /// Returns the largest dictionary on which a filter expression is evaluated once per dictionary value, or null if
  /// not set. See [QueryOptionKey#EXPRESSION_DICT_SIZE_THRESHOLD].
  @Nullable
  public static Integer getExpressionDictSizeThreshold(Map<String, String> queryOptions) {
    return checkedParseIntNonNegative(QueryOptionKey.EXPRESSION_DICT_SIZE_THRESHOLD,
        queryOptions.get(QueryOptionKey.EXPRESSION_DICT_SIZE_THRESHOLD));
  }

  /// Returns the forced evaluation mode of filter expressions on one dictionary-encoded column, or null if not set.
  /// See [QueryOptionKey#EXPRESSION_DICT_FILTER_MODE].
  @Nullable
  public static ExpressionDictFilterMode getExpressionDictFilterMode(Map<String, String> queryOptions) {
    String value = queryOptions.get(QueryOptionKey.EXPRESSION_DICT_FILTER_MODE);
    if (value == null) {
      return null;
    }
    try {
      return ExpressionDictFilterMode.valueOf(value.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          String.format("%s must be one of %s, got: %s", QueryOptionKey.EXPRESSION_DICT_FILTER_MODE,
              Arrays.toString(ExpressionDictFilterMode.values()), value));
    }
  }

  // --- Vector search query option accessors ---

  /// Returns the configured nprobe value for IVF_FLAT vector search, or `null` if not set.
  @Nullable
  public static Integer getVectorNprobe(Map<String, String> queryOptions) {
    String nprobe = queryOptions.get(QueryOptionKey.VECTOR_NPROBE);
    return checkedParseIntPositive(QueryOptionKey.VECTOR_NPROBE, nprobe);
  }

  /// Returns whether exact rerank is enabled for vector search. Defaults to `false`.
  public static boolean isVectorExactRerank(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.VECTOR_EXACT_RERANK));
  }

  /// Returns whether `cosineDistance` may reuse approximate distances from a paired vector index search.
  public static boolean isVectorApproximateDistance(Map<String, String> queryOptions) {
    return Boolean.parseBoolean(queryOptions.get(QueryOptionKey.VECTOR_APPROXIMATE_DISTANCE));
  }

  @Nullable
  public static Boolean getVectorExactRerank(Map<String, String> queryOptions) {
    String exactRerank = queryOptions.get(QueryOptionKey.VECTOR_EXACT_RERANK);
    return exactRerank != null ? Boolean.parseBoolean(exactRerank) : null;
  }

  /// Returns the maximum number of ANN candidates for vector search, or `null` if not set.
  @Nullable
  public static Integer getVectorMaxCandidates(Map<String, String> queryOptions) {
    String maxCandidates = queryOptions.get(QueryOptionKey.VECTOR_MAX_CANDIDATES);
    return checkedParseIntPositive(QueryOptionKey.VECTOR_MAX_CANDIDATES, maxCandidates);
  }

  /// Returns the distance threshold for vector radius/threshold search, or `null` if not set.
  @Nullable
  public static Float getVectorDistanceThreshold(Map<String, String> queryOptions) {
    String threshold = queryOptions.get(QueryOptionKey.VECTOR_DISTANCE_THRESHOLD);
    if (threshold == null) {
      return null;
    }
    try {
      float value = Float.parseFloat(threshold.trim());
      if (Float.isNaN(value) || Float.isInfinite(value)) {
        throw new IllegalArgumentException(
            QueryOptionKey.VECTOR_DISTANCE_THRESHOLD + " must be a finite number, got: " + threshold);
      }
      // Negative thresholds are valid for dot-product/inner-product distance functions
      // where VectorDistanceUtils.computeDistance returns negated dot product.
      return value;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(
          QueryOptionKey.VECTOR_DISTANCE_THRESHOLD + " must be a valid number, got: " + threshold);
    }
  }

  /// Returns the configured efSearch value for HNSW vector search, or `null` if not set.
  @Nullable
  public static Integer getVectorEfSearch(Map<String, String> queryOptions) {
    String efSearch = queryOptions.get(QueryOptionKey.VECTOR_EF_SEARCH);
    return checkedParseIntPositive(QueryOptionKey.VECTOR_EF_SEARCH, efSearch);
  }

  /// Returns whether HNSW should use relative-distance competitive checks, or `null` if not set.
  @Nullable
  public static Boolean getVectorUseRelativeDistance(Map<String, String> queryOptions) {
    return checkedParseBooleanNullable(QueryOptionKey.VECTOR_USE_RELATIVE_DISTANCE,
        queryOptions.get(QueryOptionKey.VECTOR_USE_RELATIVE_DISTANCE));
  }

  /// Returns whether HNSW should use a bounded collector queue, or `null` if not set.
  @Nullable
  public static Boolean getVectorUseBoundedQueue(Map<String, String> queryOptions) {
    return checkedParseBooleanNullable(QueryOptionKey.VECTOR_USE_BOUNDED_QUEUE,
        queryOptions.get(QueryOptionKey.VECTOR_USE_BOUNDED_QUEUE));
  }

  /// Returns whether the response must describe the spool decisions of the multi-stage planner. Defaults to `false`.
  ///
  /// @throws IllegalArgumentException if the option is set to a value other than `true` or `false`
  public static boolean isSpoolsFeedback(Map<String, String> queryOptions) {
    return Boolean.TRUE.equals(checkedParseBooleanNullable(QueryOptionKey.SPOOLS_FEEDBACK,
        queryOptions.get(QueryOptionKey.SPOOLS_FEEDBACK)));
  }

  @Nullable
  private static Boolean checkedParseBooleanNullable(String optionName, @Nullable String optionValue) {
    if (optionValue == null) {
      return null;
    }
    String normalized = optionValue.trim();
    if ("true".equalsIgnoreCase(normalized)) {
      return Boolean.TRUE;
    }
    if ("false".equalsIgnoreCase(normalized)) {
      return Boolean.FALSE;
    }
    throw new IllegalArgumentException(optionName + " must be either true or false, got: " + optionValue);
  }

  public static int getSortExchangeCopyThreshold(Map<String, String> options, int i) {
    String sortExchangeCopyThreshold = options.get(QueryOptionKey.SORT_EXCHANGE_COPY_THRESHOLD);
    if (sortExchangeCopyThreshold != null) {
      try {
        return Integer.parseInt(sortExchangeCopyThreshold);
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException(String.format("%s must be an integer, got: %s",
            QueryOptionKey.SORT_EXCHANGE_COPY_THRESHOLD, sortExchangeCopyThreshold));
      }
    }
    return i;
  }

  /// Returns the [QueryOptionKey#SEALED_IN_LIST_THRESHOLD] option, or `defaultValue` when the option is not set.
  public static int getSealedInListThreshold(Map<String, String> options, int defaultValue) {
    String threshold = options.get(QueryOptionKey.SEALED_IN_LIST_THRESHOLD);
    Integer value =
        uncheckedParseInt(QueryOptionKey.SEALED_IN_LIST_THRESHOLD, threshold != null ? threshold.trim() : null);
    return value != null ? value : defaultValue;
  }

  /// Returns the [QueryOptionKey#PREFER_SELECT_ALIAS_IN_GROUP_BY] option, or `defaultValue` when the option is not set.
  public static boolean isPreferSelectAliasInGroupBy(Map<String, String> options, boolean defaultValue) {
    String option = options.get(QueryOptionKey.PREFER_SELECT_ALIAS_IN_GROUP_BY);
    return option != null ? Boolean.parseBoolean(option) : defaultValue;
  }
}
