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
package org.apache.pinot.query;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.Closeable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import javax.annotation.Nullable;
import org.apache.calcite.config.CalciteConnectionConfig;
import org.apache.calcite.config.CalciteConnectionConfigImpl;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.hep.HepMatchOrder;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexExecutor;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.sql.SqlExplain;
import org.apache.calcite.sql.SqlExplainFormat;
import org.apache.calcite.sql.SqlExplainLevel;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.RelBuilder;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pinot.calcite.rel.logical.PinotLogicalMatch;
import org.apache.pinot.calcite.rel.rules.ImmutablePinotSortExchangeCopyRule;
import org.apache.pinot.calcite.rel.rules.PinotAggregateTypeArgumentRewriteRule;
import org.apache.pinot.calcite.rel.rules.PinotImplicitTableHintRule;
import org.apache.pinot.calcite.rel.rules.PinotJoinToDynamicBroadcastRule;
import org.apache.pinot.calcite.rel.rules.PinotRelDistributionTraitRule;
import org.apache.pinot.calcite.rel.rules.PinotRuleUtils;
import org.apache.pinot.calcite.rel.rules.PinotSortExchangeCopyRule;
import org.apache.pinot.calcite.rel.rules.ReplicatedTableValidator;
import org.apache.pinot.calcite.rex.PinotRexExecutor;
import org.apache.pinot.calcite.rex.SearchSealer;
import org.apache.pinot.calcite.sql.fun.PinotOperatorTable;
import org.apache.pinot.calcite.sql2rel.PinotConvertletTable;
import org.apache.pinot.calcite.sql2rel.PinotRelDecorrelator;
import org.apache.pinot.common.catalog.PinotCatalogReader;
import org.apache.pinot.common.config.provider.TableCache;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.common.utils.helix.InstanceCapability;
import org.apache.pinot.core.routing.MultiClusterRoutingContext;
import org.apache.pinot.query.catalog.PinotCatalog;
import org.apache.pinot.query.catalog.PinotTable;
import org.apache.pinot.query.context.PhysicalPlannerContext;
import org.apache.pinot.query.context.PlannerContext;
import org.apache.pinot.query.context.RuleTimingPlannerListener;
import org.apache.pinot.query.planner.PlannerUtils;
import org.apache.pinot.query.planner.SubPlan;
import org.apache.pinot.query.planner.explain.AskingServerStageExplainer;
import org.apache.pinot.query.planner.explain.MultiStageExplainAskingServersUtils;
import org.apache.pinot.query.planner.explain.PhysicalExplainPlanVisitor;
import org.apache.pinot.query.planner.logical.PinotLogicalQueryPlanner;
import org.apache.pinot.query.planner.logical.RelToPlanNodeConverter;
import org.apache.pinot.query.planner.logical.SpoolMode;
import org.apache.pinot.query.planner.logical.TransformationTracker;
import org.apache.pinot.query.planner.physical.DispatchableSubPlan;
import org.apache.pinot.query.planner.physical.PinotDispatchPlanner;
import org.apache.pinot.query.planner.physical.v2.PRelNode;
import org.apache.pinot.query.planner.physical.v2.PRelNodeTreeValidator;
import org.apache.pinot.query.planner.physical.v2.PlanFragmentAndMailboxAssignment;
import org.apache.pinot.query.planner.physical.v2.RelToPRelConverter;
import org.apache.pinot.query.planner.plannode.PlanNode;
import org.apache.pinot.query.planner.rules.PinotRuleSet;
import org.apache.pinot.query.planner.spi.Phase;
import org.apache.pinot.query.routing.WorkerManager;
import org.apache.pinot.query.type.TypeFactory;
import org.apache.pinot.query.validate.BytesCastVisitor;
import org.apache.pinot.query.validate.GroupByAliasShadowedByColumnException;
import org.apache.pinot.query.validate.MatchRecognizeValidator;
import org.apache.pinot.query.validate.RowExpressionValidationVisitor;
import org.apache.pinot.spi.exception.QueryErrorCode;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Broker.Request.QueryOptionKey;
import org.apache.pinot.sql.parsers.CalciteSqlParser;
import org.apache.pinot.sql.parsers.SqlNodeAndOptions;
import org.apache.pinot.sql.parsers.parser.SqlPhysicalExplain;
import org.immutables.value.Value;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The `QueryEnvironment` contains the main entrypoint for query planning.
///
/// It provide the higher level entry interface to convert a SQL string into a [DispatchableSubPlan].
/// It is also used to execute some static analysis on the query like to determine if it can be compiled or get the
/// tables involved in the query.
///
/// Queries are first compiled with Calcite into [CompiledQuery] objects, which can then be used to plan, explain
/// or get the tables involved in the query. These later processes are Pinot specific. They include for example how to
/// distribute the query to the workers, which is not a Calcite native concept.
///
/// To learn more about Calcite compilation process, read
/// [this Querify Labs post](https://www.querifylabs.com/blog/relational-operators-in-apache-calcite).

//TODO: We should consider splitting this class in two: One that is used for parsing and one that is used for
// executing queries. This would allow us to remove the worker manager from the parsing environment and therefore
// make sure there is a worker manager when executing queries.
@Value.Enclosing
public class QueryEnvironment {
  private static final CalciteConnectionConfig CONNECTION_CONFIG;
  private static final Logger LOGGER = LoggerFactory.getLogger(QueryEnvironment.class);

  static {
    // We set Calcite configuration as case-sensitive at all timesk, even when Pinot is configured as case-insensitive.
    // This is because Calcite is way too invasive when configured as case-insensitive and doing so leads to all
    // identifiers being transformed to lower-case after the compilation and validation stage, which is cumbersome for
    // further processing of the query.
    // Instead of configuring Calcite as case-insensitive, we force the case-insensitive behavior in specific places
    // such as [DispatchablePlanVisitor.visitTableScan] and [PinotNameMatcher] used by [PinotCatalogReader].
    Properties connectionConfigProperties = new Properties();
    connectionConfigProperties.setProperty(CalciteConnectionProperty.CASE_SENSITIVE.camelName(), "true");
    CONNECTION_CONFIG = new CalciteConnectionConfigImpl(connectionConfigProperties);
  }

  private final TypeFactory _typeFactory = new TypeFactory();
  private final FrameworkConfig _config;
  private final CalciteCatalogReader _catalogReader;
  private final HepProgram _optProgram;
  // Same as _optProgram, but rewrites ANY_VALUE(expr) to ANY_VALUE(expr, 'dataType') as well
  private final HepProgram _inferAnyValueTypeOptProgram;
  private final Config _envConfig;
  private final PinotCatalog _catalog;
  private final Set<String> _defaultDisabledPlannerRules;
  private final MultiClusterRoutingContext _multiClusterRoutingContext;

  public QueryEnvironment(Config config) {
    this(config, null);
  }

  public QueryEnvironment(Config config, MultiClusterRoutingContext multiClusterRoutingContext) {
    _envConfig = config;
    String database = config.getDatabase();
    _catalog = new PinotCatalog(config.getTableCache(), database);
    CalciteSchema rootSchema = CalciteSchema.createRootSchema(false, false, database, _catalog);
    _config = Frameworks.newConfigBuilder()
        .traitDefs()
        .operatorTable(PinotOperatorTable.instance(config.isNullHandlingEnabled()))
        .defaultSchema(rootSchema.plus())
        .sqlToRelConverterConfig(PinotRuleUtils.PINOT_SQL_TO_REL_CONFIG)
        .build();
    _catalogReader = new PinotCatalogReader(
        rootSchema, List.of(database), _typeFactory, CONNECTION_CONFIG, config.isCaseSensitive());
    _defaultDisabledPlannerRules = _envConfig.defaultDisabledPlannerRules();
    // default optProgram with no skip rule options and no use rule options
    _optProgram = getOptProgram(_envConfig.getRuleSet(), Set.of(), Set.of(), _defaultDisabledPlannerRules, false);
    _inferAnyValueTypeOptProgram =
        getOptProgram(_envConfig.getRuleSet(), Set.of(), Set.of(), _defaultDisabledPlannerRules, true);
    _multiClusterRoutingContext = multiClusterRoutingContext;
  }

  public QueryEnvironment(String database, TableCache tableCache, @Nullable WorkerManager workerManager) {
    this(database, tableCache, workerManager, true);
  }

  public QueryEnvironment(String database, TableCache tableCache, @Nullable WorkerManager workerManager,
      boolean nullHandlingEnabled) {
    this(configBuilder()
        .requestId(-1L)
        .database(database)
        .tableCache(tableCache)
        .workerManager(workerManager)
        .isNullHandlingEnabled(nullHandlingEnabled)
        .build());
  }

  /// Returns a planner context that can be used to either parse, explain or execute a query.
  private PlannerContext getPlannerContext(SqlNodeAndOptions sqlNodeAndOptions) {
    WorkerManager workerManager = getWorkerManager(sqlNodeAndOptions);
    Map<String, String> options = sqlNodeAndOptions.getOptions();
    if (Boolean.parseBoolean(options.get(QueryOptionKey.EXCLUDE_VIRTUAL_COLUMNS))) {
      _catalog.configureVirtualColumnExclusion(true);
    }

    boolean inferAnyValueType = QueryOptionsUtils.isInferAnyValueType(options);
    HepProgram optProgram = inferAnyValueType ? _inferAnyValueTypeOptProgram : _optProgram;
    Set<String> useRuleSet = new HashSet<>(QueryOptionsUtils.getUsePlannerRules(options));
    if (Boolean.parseBoolean(options.get(QueryOptionKey.AUTO_REWRITE_AGGREGATION_TYPE))) {
      useRuleSet.add(CommonConstants.Broker.PlannerRuleNames.AGGREGATE_FUNCTION_REWRITE);
    }
    if (MapUtils.isNotEmpty(options)) {
      Set<String> skipRuleSet = QueryOptionsUtils.getSkipPlannerRules(options);
      if (!skipRuleSet.isEmpty() || !useRuleSet.isEmpty()) {
        // dynamically create optProgram according to rule options
        optProgram = getOptProgram(_envConfig.getRuleSet(), skipRuleSet, useRuleSet, _defaultDisabledPlannerRules,
            inferAnyValueType);
      }
    }
    int sortExchangeCopyLimit = QueryOptionsUtils.getSortExchangeCopyThreshold(options,
        _envConfig.defaultSortExchangeCopyLimit());
    boolean usePhysicalOptimizer = QueryOptionsUtils.isUsePhysicalOptimizer(options,
        _envConfig.defaultUsePhysicalOptimizer());
    HepProgram traitProgram = getTraitProgram(
        workerManager, _envConfig, usePhysicalOptimizer, useRuleSet, sortExchangeCopyLimit);
    SqlExplainFormat format = SqlExplainFormat.DOT;
    if (sqlNodeAndOptions.getSqlNode().getKind().equals(SqlKind.EXPLAIN)) {
      SqlExplain explain = (SqlExplain) sqlNodeAndOptions.getSqlNode();
      if (explain.getFormat() != null) {
        format = explain.getFormat();
      }
    }
    PhysicalPlannerContext physicalPlannerContext = null;
    if (usePhysicalOptimizer && _envConfig.getWorkerManager() != null) {
      workerManager = _envConfig.getWorkerManager();
      physicalPlannerContext = new PhysicalPlannerContext(workerManager.getRoutingManager(),
          workerManager.getHostName(), workerManager.getPort(), _envConfig.getRequestId(),
          workerManager.getInstanceId(), sqlNodeAndOptions.getOptions(),
          _envConfig.defaultUseLiteMode(), _envConfig.defaultRunInBroker(), _envConfig.defaultUseBrokerPruning(),
          _envConfig.defaultLiteModeLeafStageLimit(), _envConfig.defaultHashFunction(),
          _envConfig.defaultLiteModeLeafStageFanOutAdjustedLimit(), _envConfig.defaultLiteModeEnableJoins(),
          _multiClusterRoutingContext);
    }
    return new PlannerContext(_config, _catalogReader, _typeFactory, optProgram, traitProgram,
        sqlNodeAndOptions.getOptions(), _envConfig, format, physicalPlannerContext);
  }

  /// @deprecated Use [#compile] and then [plan][CompiledQuery#planQuery(long)] the returned query instead
  @VisibleForTesting
  @Deprecated
  public DispatchableSubPlan planQuery(String sqlQuery) {
    try (CompiledQuery compiledQuery = compile(sqlQuery)) {
      return compiledQuery.planQuery(0).getQueryPlan();
    }
  }

  @Nullable
  private WorkerManager getWorkerManager(SqlNodeAndOptions sqlNodeAndOptions) {
    String inferPartitionHint = sqlNodeAndOptions.getOptions()
        .get(CommonConstants.Broker.Request.QueryOptionKey.INFER_PARTITION_HINT);
    WorkerManager workerManager = _envConfig.getWorkerManager();

    if (inferPartitionHint == null) {
      return _envConfig.defaultInferPartitionHint() ? workerManager : null;
    }
    switch (inferPartitionHint.toLowerCase()) {
      case "true":
        return workerManager;
      case "false":
        return null;
      default:
        throw new RuntimeException("Invalid value for query option '"
            + CommonConstants.Broker.Request.QueryOptionKey.INFER_PARTITION_HINT + "': "
            + inferPartitionHint);
    }
  }

  private QueryEnvironment.QueryPlannerResult getQueryPlannerResult(PlannerContext plannerContext,
      DispatchableSubPlan dispatchableSubPlan, String explainStr, Set<String> tableNames) {
    Map<String, String> extraFields = new HashMap<>();
    if (plannerContext.getPlannerOutput().containsKey(RuleTimingPlannerListener.RULE_TIMINGS)) {
      extraFields.put(RuleTimingPlannerListener.RULE_TIMINGS,
          plannerContext.getPlannerOutput().get(RuleTimingPlannerListener.RULE_TIMINGS));
    }
    int liteModeEffectiveSortLimit = -1;
    PhysicalPlannerContext physicalPlannerContext = plannerContext.getPhysicalPlannerContext();
    if (physicalPlannerContext != null) {
      liteModeEffectiveSortLimit = physicalPlannerContext.getLiteModeEffectiveSortLimit();
    }
    return new QueryPlannerResult(dispatchableSubPlan, explainStr, tableNames, extraFields,
        liteModeEffectiveSortLimit);
  }

  /// @deprecated Use [#compile] and then [explain][CompiledQuery#explain(long) ] the returned query instead
  @VisibleForTesting
  @Deprecated
  public String explainQuery(String sqlQuery, long requestId) {
    SqlNodeAndOptions sqlNodeAndOptions = CalciteSqlParser.compileToSqlNodeAndOptions(sqlQuery);
    try (CompiledQuery compiledQuery = compile(sqlQuery, sqlNodeAndOptions)) {
      QueryPlannerResult queryPlannerResult = compiledQuery.explain(requestId, null);
      return queryPlannerResult.getExplainPlan();
    }
  }

  public CompiledQuery compile(String sqlQuery) {
    return compile(sqlQuery, CalciteSqlParser.compileToSqlNodeAndOptions(sqlQuery));
  }

  /// Given a query, parses, validates and optimizes the query into a [CompiledQuery].
  ///
  /// The returned query can then be planned, explained or used to get the tables involved in the query.
  ///
  /// @throws QueryException if the query cannot be compiled. Usual error types are QueryErrorCode.SQL_PARSING and
  /// QueryErrorCode.QUERY_VALIDATION. QueryErrorCode.QUERY_EXECUTION is also possible if there is an error when
  /// a function call is reduced into a constant.
  public CompiledQuery compile(String sqlQuery, SqlNodeAndOptions sqlNodeAndOptions) {
    PlannerContext plannerContext = null;
    try {
      plannerContext = getPlannerContext(sqlNodeAndOptions);

      SqlNode sqlNode = sqlNodeAndOptions.getSqlNode();
      SqlNode queryNode;
      if (sqlNode.getKind().equals(SqlKind.EXPLAIN)) {
        queryNode = ((SqlExplain) sqlNode).getExplicandum();
      } else {
        queryNode = sqlNode;
      }
      RelRoot relRoot = compileQuery(queryNode, plannerContext);
      return new CompiledQuery(_envConfig.getDatabase(), sqlQuery, relRoot, plannerContext, sqlNodeAndOptions);
    } catch (QueryException e) {
      if (plannerContext != null) {
        plannerContext.close();
        if (plannerContext.getValidator().isGroupByNameResolvedToShadowedColumn()) {
          // Lets callers retry with preferSelectAliasInGroupBy. With the column, the query can fail in the validation
          // or later, for example when HAVING compares the name with a literal of the type of the alias
          throw new GroupByAliasShadowedByColumnException(e);
        }
      }
      throw e;
    } catch (Throwable t) {
      if (plannerContext != null) {
        plannerContext.close();
      }
      throw QueryErrorCode.SQL_PARSING.asException("Error composing query plan: " + t.getMessage(), t);
    }
  }

  /// @deprecated Use [#compile] and then [getTableNames][CompiledQuery#getTableNames()] the returned query instead
  @VisibleForTesting
  @Deprecated
  public List<String> getTableNamesForQuery(String sqlQuery) {
    try (CompiledQuery compiledQuery = compile(sqlQuery, CalciteSqlParser.compileToSqlNodeAndOptions(sqlQuery))) {
      return new ArrayList<>(compiledQuery.getTableNames());
    }
  }

  /// Returns whether the query can be successfully compiled in this query environment
  public boolean canCompileQuery(String query) {
    try (CompiledQuery compiledQuery = compile(query)) {
      return true;
    } catch (QueryException e) {
      return false;
    }
  }

  /// Validates the query without converting or optimizing it, which costs less than [#compile(String,
  /// SqlNodeAndOptions)]. The validation changes the parsed query.
  ///
  /// @throws QueryException if the query does not validate, e.g. because of an invalid query option
  public void validate(SqlNodeAndOptions sqlNodeAndOptions) {
    try (PlannerContext plannerContext = getPlannerContext(sqlNodeAndOptions)) {
      validate(sqlNodeAndOptions.getSqlNode(), plannerContext);
    } catch (QueryException e) {
      throw e;
    } catch (RuntimeException e) {
      throw QueryErrorCode.QUERY_VALIDATION.asException(e.getMessage(), e);
    }
  }

  /// Results of planning a query
  public static class QueryPlannerResult {
    private final DispatchableSubPlan _dispatchableSubPlan;
    private final String _explainPlan;
    private final Set<String> _tableNames;
    private final Map<String, String> _extraFields;
    private final int _liteModeEffectiveSortLimit;

    QueryPlannerResult(@Nullable DispatchableSubPlan dispatchableSubPlan, @Nullable String explainPlan,
        Set<String> tableNames, Map<String, String> extraFields,
        int liteModeEffectiveSortLimit) {
      _dispatchableSubPlan = dispatchableSubPlan;
      _explainPlan = explainPlan;
      _tableNames = tableNames;
      _extraFields = extraFields;
      _liteModeEffectiveSortLimit = liteModeEffectiveSortLimit;
    }

    public String getExplainPlan() {
      return _explainPlan;
    }

    public DispatchableSubPlan getQueryPlan() {
      return _dispatchableSubPlan;
    }

    public Set<String> getTableNames() {
      return _tableNames;
    }

    public Map<String, String> getExtraFields() {
      return _extraFields;
    }

    public boolean isLiteModeImplicitSortApplied() {
      return _liteModeEffectiveSortLimit >= 0;
    }

    public int getLiteModeEffectiveSortLimit() {
      return _liteModeEffectiveSortLimit;
    }
  }

  // --------------------------------------------------------------------------
  // steps
  // --------------------------------------------------------------------------

  private RelRoot compileQuery(SqlNode sqlNode, PlannerContext plannerContext) {
    SqlNode validated = validate(sqlNode, plannerContext);
    RelRoot relation = toRelation(validated, plannerContext);
    RelNode optimized = optimize(relation, plannerContext);
    if (plannerContext.isUsePhysicalOptimizer()) {
      Preconditions.checkNotNull(plannerContext.getPhysicalPlannerContext(), "Physical planner context is null");
      optimized = RelToPRelConverter.toPRelNode(optimized, plannerContext.getPhysicalPlannerContext(),
          _envConfig.getTableCache()).unwrap();
      PRelNodeTreeValidator.validate((PRelNode) optimized, plannerContext.getPhysicalPlannerContext());
    }
    return relation.withRel(optimized);
  }

  /// Query validation is a transformation from SqlNode to SqlNode where each node is validated.
  ///
  /// In Calcite a SqlNode is a tree of nodes where each node is a part of the SQL query. These nodes are the output of
  /// the parsing process and are actually bound to the SQL text being written (ie they include the line and column
  /// where each node starts and ends in the SQL text).
  ///
  /// The parser is responsible for creating these nodes, but doesn't validate their semantic. For example, they may
  /// be using tables that doesn't exist or calling functions with arguments of an incorrect type. The validation
  /// process is where these errors are caught.
  ///
  /// In case there is no error, the returned tree is semantically the same as the input tree, but it is now typed and
  /// may be slightly different. For example, a function call may have its arguments casted to the correct type (only
  /// in case it was legal to apply an automatic cast for these types!).
  private SqlNode validate(SqlNode sqlNode, PlannerContext plannerContext) {
    try {
      // MATCH_RECOGNIZE checks and rewrites must run on the raw SqlNode tree: the omitted-vs-explicit AFTER MATCH
      // distinction is lost during conversion to RelNode, and some unsupported constructs fail inside
      // SqlToRelConverter with an assertion instead of a usable message. See MatchRecognizeValidator.
      MatchRecognizeValidator matchRecognizeValidator = new MatchRecognizeValidator();
      sqlNode.accept(matchRecognizeValidator);
      if (matchRecognizeValidator.hasMatchRecognize()) {
        if (plannerContext.isUsePhysicalOptimizer()) {
          PhysicalPlannerContext physicalPlannerContext = plannerContext.getPhysicalPlannerContext();
          boolean useLiteMode = physicalPlannerContext != null && physicalPlannerContext.isUseLiteMode();
          throw new MatchRecognizeValidator.UnsupportedMatchRecognizeException(
              "MATCH_RECOGNIZE is not supported by the multi-stage physical optimizer"
                  + (useLiteMode ? " in lite mode" : "")
                  + ". Retry with the query option 'usePhysicalOptimizer=false'.");
        }
        plannerContext.markContainsMatchRecognize();
      }
      SqlNode validated = plannerContext.getValidator().validate(sqlNode);
      if (!validated.getKind().belongsTo(SqlKind.QUERY)) {
        throw new IllegalArgumentException("Unsupported SQL query, failed to validate query:\n" + sqlNode);
      }
      validated.accept(new BytesCastVisitor(plannerContext.getValidator()));
      validated.accept(new RowExpressionValidationVisitor());
      return validated;
    } catch (QueryException e) {
      throw e;
    } catch (CalciteContextException e) {
      throw CalciteContextExceptionClassifier.classifyValidationException(e);
    } catch (Throwable e) {
      throw QueryErrorCode.QUERY_VALIDATION.asException(e.getMessage(), e);
    }
  }

  /// Converts a validated SqlNode into a relational expression formed by a [RelRoot] which contains a [RelNode].
  ///
  /// In Calcite a RelNode is a tree of nodes where each node is a part of the relational algebra. Contrary to
  /// SqlNode, RelNode is not bound to the SQL text being written and they are always typed.
  ///
  /// The tree returned here may have been slightly modifies. For example, function calls whose arguments are constants
  /// may have been reduced to a constant. Some other modifications may have also been applied.
  /// See [SqlToRelConverter.Config#isExpand()].
  ///
  /// It is important to notice that the returned tree is not yet [optimized][#optimize(RelRoot, PlannerContext)].
  private RelRoot toRelation(SqlNode sqlNode, PlannerContext plannerContext) {
    RelOptPlanner planner = plannerContext.getRelOptPlanner();
    RexExecutor originalExecutor = planner.getExecutor();
    if (originalExecutor == null) {
      // SqlToRelConverter transforms its RelBuilder, discarding executors provided only through the builder context.
      // Install on the per-query planner so conversion and field trimming can reuse compiled cast templates.
      planner.setExecutor(PinotRexExecutor.INSTANCE);
    }
    try {
      RexBuilder rexBuilder = new RexBuilder(_typeFactory);
      RelOptCluster cluster = RelOptCluster.create(plannerContext.getRelOptPlanner(), rexBuilder);
      SearchSealer searchSealer = plannerContext.getSearchSealer();
      SqlToRelConverter converter =
          new SqlToRelConverter(plannerContext.getPlanner(), plannerContext.getValidator(), _catalogReader, cluster,
              PinotConvertletTable.INSTANCE, _config.getSqlToRelConverterConfig());
      RelRoot relRoot;
      // Large IN lists skip SqlToRelConverter's expansion into OR; PinotConvertletTable builds one SEARCH for each.
      try (SearchSealer.MarkedInLists ignored = searchSealer.markInLists(sqlNode)) {
        relRoot = converter.convertQuery(sqlNode, false, true);
      } catch (Throwable e) {
        throw new RuntimeException("Failed to convert query to relational expression:\n" + sqlNode, e);
      }
      // Calcite keeps the MATCH_RECOGNIZE partition keys only as a bit set. Their source order can be recovered from
      // the field names only here: field trimming drops projects that only rename, so later a MATCH_RECOGNIZE input
      // can carry the table's column names instead of the aliases that PARTITION BY refers to.
      RelNode rootNode = PinotLogicalMatch.pinPartitionKeyOrder(relRoot.rel);
      PinotTable.rejectFunctionsWithColumnNamesInLiterals(rootNode);
      try {
        // NOTE: DO NOT use converter.decorrelate(sqlNode, rootNode) because the converted type check can fail. This is
        //       probably a bug in Calcite.
        // NOTE: Use PinotRelDecorrelator instead of RelDecorrelator.decorrelateQuery because Calcite still has a strict
        //       post-decorrelation type assertion (CALCITE-7379) that fails for some Pinot correlated-subquery shapes
        //       when decorrelation changes output-field nullability.
        RelBuilder relBuilder = PinotRuleUtils.PINOT_REL_FACTORY.create(cluster, null);
        rootNode = PinotRelDecorrelator.decorrelateQuery(rootNode, relBuilder);
      } catch (Throwable e) {
        throw new RuntimeException("Failed to decorrelate query:\n" + RelOptUtil.toString(rootNode), e);
      }
      try {
        rootNode = converter.trimUnusedFields(false, rootNode);
      } catch (Throwable e) {
        throw new RuntimeException("Failed to trim unused fields from query:\n" + RelOptUtil.toString(rootNode), e);
      }
      // Hide the large SEARCH calls from the optimizer. SearchSealer#unseal restores them at the end of optimize().
      rootNode = searchSealer.seal(rootNode);
      return relRoot.withRel(rootNode);
    } catch (QueryException e) {
      throw e;
    } catch (Throwable e) {
      throw QueryErrorCode.QUERY_PLANNING.asException(
          "Error converting query to relational expression: " + e.getMessage(), e);
    } finally {
      // Keep the executor policy of the subsequent optimization phase unchanged.
      planner.setExecutor(originalExecutor);
    }
  }

  /// Optimizes a relational expression formed by a [RelRoot], returning an equivalent optimized [RelNode].
  ///
  /// In order to optimize the query, we use different [programs][HepProgram] that are composed of a sequence of
  /// [rules][RelOptRule]. These rules are applied to the tree of nodes that form the relational expression and
  /// optionally generate new nodes.
  ///
  /// The result of the method is an optimized tree of nodes that is semantically equivalent to the input tree, but
  /// may be more efficient to execute. This doesn't mean that the query is ready to use. In fact, in fact it can be
  /// further optimized by applying Pinot specific. But this is the further we can go with Calcite.
  private RelNode optimize(RelRoot relRoot, PlannerContext plannerContext) {
    // TODO: add support for cost factory
    try {
      RelOptPlanner optPlanner = plannerContext.getRelOptPlanner();
      optPlanner.setRoot(relRoot.rel);
      RuleTimingPlannerListener listener = new RuleTimingPlannerListener(plannerContext);
      optPlanner.addListener(listener);
      RelNode optimized = optPlanner.findBestExp();
      listener.printRuleTimings();
      listener.populateRuleTimings();
      RelOptPlanner traitPlanner = plannerContext.getRelTraitPlanner();
      traitPlanner.setRoot(optimized);
      // Everything after optimization (EXPLAIN, plan node conversion, physical planning) sees plain SEARCH calls.
      optimized = plannerContext.getSearchSealer().unseal(traitPlanner.findBestExp());
      // Only an environment with a worker manager dispatches the plan. One without, like a controller's, compiles the
      // query for its table names, and may not have the config of the broker that runs it. The physical optimizer
      // ignores the is_replicated hint.
      if (_envConfig.getWorkerManager() != null && !plannerContext.isUsePhysicalOptimizer()) {
        ReplicatedTableValidator.validate(optimized);
      }
      return optimized;
    } catch (Throwable e) {
      throw QueryErrorCode.QUERY_PLANNING.asException("Error optimizing query: " + e.getMessage(), e);
    }
  }

  private DispatchableSubPlan toDispatchableSubPlan(RelRoot relRoot, PlannerContext plannerContext) {
    return toDispatchableSubPlan(relRoot, plannerContext, null);
  }

  private DispatchableSubPlan toDispatchableSubPlan(RelRoot relRoot, PlannerContext plannerContext,
      @Nullable TransformationTracker.Builder<PlanNode, RelNode> tracker) {
    if (plannerContext.containsMatchRecognize()) {
      checkServersSupportMatchRecognize();
    }
    long requestId = _envConfig.getRequestId();
    if (plannerContext.isUsePhysicalOptimizer()) {
      Pair<SubPlan, PlanFragmentAndMailboxAssignment.Result> plan = PinotLogicalQueryPlanner.makePlanV2(relRoot,
          plannerContext.getPhysicalPlannerContext());
      PinotDispatchPlanner pinotDispatchPlanner = new PinotDispatchPlanner(plannerContext,
          _envConfig.getWorkerManager(), requestId, _envConfig.getTableCache());
      return pinotDispatchPlanner.createDispatchableSubPlanV2(plan.getLeft(), plan.getRight());
    }
    Map<String, String> options = plannerContext.getOptions();
    SubPlan plan = PinotLogicalQueryPlanner.makePlan(relRoot, tracker, getSpoolMode(options),
        isSpoolsFeedback(options), _envConfig.defaultHashFunction(), pruneUnnestColumns(options),
        serversSupportReceiverSpecs());
    PinotDispatchPlanner pinotDispatchPlanner =
        new PinotDispatchPlanner(plannerContext, _envConfig.getWorkerManager(), _envConfig.getRequestId(),
            _envConfig.getTableCache());
    return pinotDispatchPlanner.createDispatchableSubPlan(plan, _multiClusterRoutingContext);
  }

  /// A server that predates `MATCH_RECOGNIZE` cannot read its plan node and fails the query with an error that does
  /// not say why, for example while a rolling upgrade is in progress. Rejects the query with an actionable error
  /// instead, until every server advertises [InstanceCapability#MSE_MATCH_RECOGNIZE]. The routing manager computes the
  /// minimum revision from the instance configs that it already reads, so the check costs no ZooKeeper access. The
  /// minimum covers the instance config of every server, also of a disabled, stopped or decommissioned one.
  ///
  /// It runs where the dispatchable plan is built, so the execution and every `EXPLAIN` that plans the implementation
  /// fail. `EXPLAIN PLAN WITHOUT IMPLEMENTATION` builds no dispatchable plan and still returns the logical plan.
  private void checkServersSupportMatchRecognize() {
    WorkerManager workerManager = _envConfig.getWorkerManager();
    if (workerManager == null) {
      // Without a worker manager there are no servers to dispatch to.
      return;
    }
    InstanceCapability capability = InstanceCapability.MSE_MATCH_RECOGNIZE;
    if (workerManager.getRoutingManager().getMinServerCapabilityRevision(capability) < capability.revision()) {
      throw QueryErrorCode.QUERY_PLANNING.asException("MATCH_RECOGNIZE requires every server to support it, but the "
          + "instance config of at least one server, possibly a disabled, stopped or decommissioned one, does not "
          + "advertise the instance capability '" + capability + "'. Upgrade all servers to a version that supports "
          + "MATCH_RECOGNIZE, or drop the instance configs of servers that no longer exist, and retry. The broker log "
          + "names the servers below the required revision.");
    }
  }

  // --------------------------------------------------------------------------
  // utils
  // --------------------------------------------------------------------------

  /// Creates and returns a HepProgram that performs mostly logical transformations.
  /// It performs several phases of rule application over the parsed decorrelated trimmed plan:
  /// - In the first phase, it prunes the applies BASIC_RULES that are almost always helpful to simplify logical plan
  /// - In the second phase, it performs predicate pushdown -> projection pushdown -> predicate pushdown.
  /// - In the third phase, the logical plan is prune with PRUNE_RULES.
  ///
  /// @param skipRuleSet parsed skipped rule name set from query options
  /// @param useRuleSet parsed use rule set from query options
  /// @param defaultDisabledRuleSet parsed default disabled rule set from broker config
  /// @param inferAnyValueType whether ANY_VALUE gets the data type argument of its argument's type
  /// @return HepProgram that performs logical transformations
  private static HepProgram getOptProgram(PinotRuleSet ruleSet, Set<String> skipRuleSet, Set<String> useRuleSet,
      Set<String> defaultDisabledRuleSet, boolean inferAnyValueType) {
    HepProgramBuilder hepProgramBuilder = new HepProgramBuilder();
    // Set the match order as DEPTH_FIRST. The default is arbitrary which works the same as DEPTH_FIRST, but it's
    // best to be explicit.
    hepProgramBuilder.addMatchOrder(HepMatchOrder.DEPTH_FIRST);

    // ----
    // Rules are disabled if its corresponding value is set to false in ruleFlags.
    // Sources come from PinotRuleSet (after every RuleSetCustomizer ran); per-query
    // skip/use options are then applied by filterRuleList on a fresh copy.
    List<RelOptRule> basicRules =
        filterRuleList(ruleSet.rulesFor(Phase.BASIC), skipRuleSet, useRuleSet, defaultDisabledRuleSet);
    List<RelOptRule> filterPushdownRules =
        filterRuleList(ruleSet.rulesFor(Phase.FILTER_PUSHDOWN), skipRuleSet, useRuleSet, defaultDisabledRuleSet);
    List<RelOptRule> projectPushdownRules =
        filterRuleList(ruleSet.rulesFor(Phase.PROJECT_PUSHDOWN), skipRuleSet, useRuleSet, defaultDisabledRuleSet);
    List<RelOptRule> pruneRules =
        filterRuleList(ruleSet.rulesFor(Phase.PRUNE), skipRuleSet, useRuleSet, defaultDisabledRuleSet);

    // Run the Calcite CORE rules using 1 HepInstruction per rule. We use 1 HepInstruction per rule for simplicity:
    // the rules used here can rest assured that they are the only ones evaluated in a dedicated graph-traversal.
    for (RelOptRule relOptRule : basicRules) {
      // Supplies the data type argument before AggregateCaseToFilter, which rewrites only one-argument calls: its
      // ARRAY_AGG(expression) FILTER (WHERE condition) form of ARRAY_AGG(CASE WHEN ...) fails at runtime.
      if (relOptRule.toString().equals(CommonConstants.Broker.PlannerRuleNames.AGGREGATE_CASE_TO_FILTER)) {
        hepProgramBuilder.addRuleInstance(PinotAggregateTypeArgumentRewriteRule.ARRAY_AGG_ONLY);
      }
      hepProgramBuilder.addRuleInstance(relOptRule);
    }
    // Required for FIRST_WITH_TIME, LAST_WITH_TIME, ARRAY_AGG and string MODE, so the rule options do not filter it.
    hepProgramBuilder.addRuleInstance(inferAnyValueType ? PinotAggregateTypeArgumentRewriteRule.INSTANCE
        : PinotAggregateTypeArgumentRewriteRule.WITHOUT_ANY_VALUE);

    // ----
    // Pushdown filters using a single HepInstruction.
    hepProgramBuilder.addRuleCollection(filterPushdownRules);

    // Pushdown projects after first filter pushdown to minimize projected columns.
    hepProgramBuilder.addRuleCollection(projectPushdownRules);

    // Pushdown filters again since filter should be pushed down at the lowest level, after project pushdown.
    hepProgramBuilder.addRuleCollection(filterPushdownRules);

    // ----
    // Prune duplicate/unnecessary nodes using a single HepInstruction.
    // TODO: We can consider using HepMatchOrder.TOP_DOWN if we find cases where it would help.
    hepProgramBuilder.addRuleCollection(pruneRules);

    return hepProgramBuilder.build();
  }

  /// Filter static RuleSet according to query options
  /// The filtering is done via checking query option with
  /// key returning from [CommonConstants.Broker].skipRule(rule description).
  ///
  /// @param rules static list of rules
  /// @param skipRuleSet skip rule set from options
  /// @param useRuleSet use rule set from options
  /// @param defaultDisabledRuleSet default disabled rule set from config
  /// @return filtered list of rules
  private static List<RelOptRule> filterRuleList(List<RelOptRule> rules, Set<String> skipRuleSet,
      Set<String> useRuleSet, Set<String> defaultDisabledRuleSet) {
    List<RelOptRule> filteredRules = new ArrayList<>();
    for (RelOptRule relOptRule : rules) {
      String ruleName = relOptRule.toString();
      if (isRuleSkipped(ruleName, skipRuleSet, useRuleSet, defaultDisabledRuleSet)) {
        continue;
      }
      filteredRules.add(relOptRule);
    }
    return filteredRules;
  }

  /// Returns whether a rule should be skipped.
  /// A rule is disabled if it is in both skipRuleSet and useRuleSet.
  ///
  /// @param ruleName description of the rule
  /// @param skipRuleSet rules to be skipped, this takes precedence over `useRuleSet`.
  /// @param useRuleSet rules to be used.
  /// @param defaultDisabledRuleSet rules disabled by default. Any rule in this set will still be applied if it's also
  ///                              present in `useRuleSet`.
  /// @return true if rule should be skipped
  private static boolean isRuleSkipped(String ruleName, Set<String> skipRuleSet, Set<String> useRuleSet,
      Set<String> defaultDisabledRuleSet) {
    if (skipRuleSet.contains(ruleName)) {
      return true;
    }
    if (defaultDisabledRuleSet.contains(ruleName)) {
      return !useRuleSet.contains(ruleName);
    }
    return false;
  }

  private static HepProgram getTraitProgram(@Nullable WorkerManager workerManager, Config config,
      boolean usePhysicalOptimizer, Set<String> useRuleSet, int sortExchangeCopyLimit) {
    HepProgramBuilder hepProgramBuilder = new HepProgramBuilder();
    PinotRuleSet ruleSet = config.getRuleSet();

    // Set the match order as BOTTOM_UP.
    hepProgramBuilder.addMatchOrder(HepMatchOrder.BOTTOM_UP);

    // ----
    // Run pinot specific rules that should run after all other rules, using 1 HepInstruction per rule.
    if (!usePhysicalOptimizer) {
      // POST_LOGICAL list comes from PinotRuleSet; we copy it because we may need to
      // swap every PinotSortExchangeCopyRule with one configured for the per-query
      // (or broker-config) sortExchangeCopyLimit if it differs from the rule's default.
      List<RelOptRule> postLogical = new ArrayList<>(ruleSet.rulesFor(Phase.POST_LOGICAL));
      if (sortExchangeCopyLimit != PinotSortExchangeCopyRule.SORT_EXCHANGE_COPY.config.getFetchLimitThreshold()) {
        PinotSortExchangeCopyRule overridden = ImmutablePinotSortExchangeCopyRule.Config.builder()
            .from(PinotSortExchangeCopyRule.Config.DEFAULT)
            .fetchLimitThreshold(sortExchangeCopyLimit)
            .build()
            .toRule();
        postLogical.replaceAll(r -> r instanceof PinotSortExchangeCopyRule ? overridden : r);
      }
      for (RelOptRule relOptRule : postLogical) {
        if (isEligibleQueryPostRule(relOptRule, config)) {
          hepProgramBuilder.addRuleInstance(relOptRule);
        }
      }
      // Enriched joins have been removed. The JoinToEnrichedJoin planner rule is intentionally not registered here
      // so that queries requesting it (via usePlannerRules) are silently ignored rather than failing. See
      // CommonConstants.Broker.PlannerRuleNames#JOIN_TO_ENRICHED_JOIN.
    } else {
      for (RelOptRule relOptRule : ruleSet.rulesFor(Phase.POST_LOGICAL_PHYSICAL_OPT)) {
        if (isEligibleQueryPostRule(relOptRule, config)) {
          hepProgramBuilder.addRuleInstance(relOptRule);
        }
      }
    }
    if (!usePhysicalOptimizer) {
      // apply RelDistribution trait to all nodes — these rules depend on the
      // per-query WorkerManager, so they stay outside PinotRuleSet.
      if (workerManager != null) {
        hepProgramBuilder.addRuleInstance(PinotImplicitTableHintRule.withWorkerManager(workerManager));
      }
      hepProgramBuilder.addRuleInstance(PinotRelDistributionTraitRule.INSTANCE);
    }
    return hepProgramBuilder.build();
  }

  // This method is used to filter out post rules that are not eligible to run based on the config.
  private static boolean isEligibleQueryPostRule(RelOptRule relOptRule, Config config) {
    if (relOptRule instanceof PinotJoinToDynamicBroadcastRule && !config.defaultEnableDynamicFilteringSemiJoin()) {
      return false;
    }
    return true;
  }

  public static ImmutableQueryEnvironment.Config.Builder configBuilder() {
    return ImmutableQueryEnvironment.Config.builder();
  }

  /// Whether every server can run send nodes whose receivers read different data, see
  /// [InstanceCapability#MSE_RECEIVER_SPECS]. During a rolling upgrade this is false, and spools only group stages
  /// that output the same columns.
  private boolean serversSupportReceiverSpecs() {
    WorkerManager workerManager = _envConfig.getWorkerManager();
    if (workerManager == null) {
      return false;
    }
    InstanceCapability capability = InstanceCapability.MSE_RECEIVER_SPECS;
    return workerManager.getRoutingManager().getMinServerCapabilityRevision(capability) >= capability.revision();
  }

  /// Returns the spool mode of the query: the [CommonConstants.Broker.Request.QueryOptionKey#USE_SPOOLS] query option
  /// when it is set, or [Config#defaultSpoolMode()] otherwise.
  ///
  /// @throws QueryException with [QueryErrorCode#QUERY_VALIDATION] if the query option is not a valid [SpoolMode].
  public SpoolMode getSpoolMode(Map<String, String> options) {
    return getSpoolMode(options, _envConfig.defaultSpoolMode());
  }

  public static SpoolMode getSpoolMode(Map<String, String> options, SpoolMode defaultMode) {
    String optionValue = options.get(CommonConstants.Broker.Request.QueryOptionKey.USE_SPOOLS);
    if (optionValue == null) {
      return defaultMode;
    }
    try {
      return SpoolMode.fromString(optionValue);
    } catch (IllegalArgumentException e) {
      throw QueryErrorCode.QUERY_VALIDATION.asException(e.getMessage(), e);
    }
  }

  /// Whether the response must describe the spool decisions of the planner. See
  /// [CommonConstants.Broker.Request.QueryOptionKey#SPOOLS_FEEDBACK].
  ///
  /// @throws QueryException with [QueryErrorCode#QUERY_VALIDATION] if the query option is not `true` or `false`.
  public static boolean isSpoolsFeedback(Map<String, String> options) {
    try {
      return QueryOptionsUtils.isSpoolsFeedback(options);
    } catch (IllegalArgumentException e) {
      throw QueryErrorCode.QUERY_VALIDATION.asException(e.getMessage(), e);
    }
  }

  /// Whether to prune unused input (passthrough) columns from the UNNEST output. Defaults to the broker config
  /// [Config#defaultUnnestColumnPruning()] (itself `false` by default) because a broker emitting the
  /// smaller schema cannot be honored by an un-upgraded server; enable only once all servers support it. Can be
  /// overridden per query via [CommonConstants.Broker.Request.QueryOptionKey#UNNEST_COLUMN_PRUNING].
  ///
  /// NOTE: This is a no-op under `usePhysicalOptimizer` (the v2 path does not go through
  /// [org.apache.pinot.query.planner.logical.RelToPlanNodeConverter]).
  public boolean pruneUnnestColumns(Map<String, String> options) {
    String optionValue = options.get(CommonConstants.Broker.Request.QueryOptionKey.UNNEST_COLUMN_PRUNING);
    if (optionValue == null) {
      return _envConfig.defaultUnnestColumnPruning();
    }
    return Boolean.parseBoolean(optionValue);
  }

  @Value.Immutable
  public interface Config {

    long getRequestId();

    String getDatabase();

    /// In theory nullable only in tests. We should fix LiteralOnlyBrokerRequestTest to not need this.
    @Nullable
    TableCache getTableCache();

    /// The multi-stage planner's per-phase Calcite rule lists. Defaults to the
    /// process-wide singleton built from [java.util.ServiceLoader]-discovered
    /// [org.apache.pinot.query.planner.spi.RuleSetCustomizer]s, so per-query [Config] instances do not
    /// repeat discovery work.
    @Value.Default
    default PinotRuleSet getRuleSet() {
      return PinotRuleSet.defaultInstance();
    }

    @Value.Default
    default boolean isNullHandlingEnabled() {
      return false;
    }

    /// Whether the schema should be considered case-insensitive.
    @Value.Default
    default boolean isCaseSensitive() {
      return !CommonConstants.Helix.DEFAULT_ENABLE_CASE_INSENSITIVE;
    }

    /// Whether to apply partition hint by default or not.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#INFER_PARTITION_HINT].
    @Value.Default
    default boolean defaultInferPartitionHint() {
      return CommonConstants.Broker.DEFAULT_INFER_PARTITION_HINT;
    }

    /// The spool mode.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#USE_SPOOLS].
    @Value.Default
    default SpoolMode defaultSpoolMode() {
      return SpoolMode.fromString(CommonConstants.Broker.DEFAULT_SPOOLS_MODE);
    }

    /// Whether to prune unused input (passthrough) columns from the UNNEST output by default.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#UNNEST_COLUMN_PRUNING].
    @Value.Default
    default boolean defaultUnnestColumnPruning() {
      return CommonConstants.Broker.DEFAULT_UNNEST_COLUMN_PRUNING;
    }

    /// Whether to only use servers for leaf stages as the workers for the intermediate stages.
    /// This is useful to control the fanout of the query and reduce data shuffling.
    @Value.Default
    default boolean defaultUseLeafServerForIntermediateStage() {
      return CommonConstants.Broker.DEFAULT_USE_LEAF_SERVER_FOR_INTERMEDIATE_STAGE;
    }

    /// Whether a replicated leaf stage sends the new segments that are not online on all of their servers yet as
    /// optional segments. See [CommonConstants.Broker#CONFIG_OF_MSE_ENABLE_REPLICATED_LEAF_OPTIONAL_SEGMENTS].
    @Value.Default
    default boolean enableReplicatedLeafOptionalSegments() {
      return CommonConstants.Broker.DEFAULT_MSE_ENABLE_REPLICATED_LEAF_OPTIONAL_SEGMENTS;
    }

    @Value.Default
    default boolean defaultEnableGroupTrim() {
      return CommonConstants.Broker.DEFAULT_MSE_ENABLE_GROUP_TRIM;
    }

    /// Whether to rewrite exact aggregations into their approximate counterparts, already resolved from the query
    /// option and the defaults. See [CommonConstants.Broker#USE_APPROXIMATE_FUNCTION].
    @Value.Default
    default boolean useApproximateFunction() {
      return CommonConstants.Broker.DEFAULT_USE_APPROXIMATE_FUNCTION;
    }

    /// Parameters appended to the rewritten calls, empty for the aggregation function defaults.
    /// See [CommonConstants.Broker#APPROXIMATE_FUNCTION_DISTINCT_COUNT_PARAMS].
    @Value.Default
    default String approximateFunctionDistinctCountParams() {
      return CommonConstants.Broker.DEFAULT_APPROXIMATE_FUNCTION_PARAMS;
    }

    @Value.Default
    default String approximateFunctionPercentileParams() {
      return CommonConstants.Broker.DEFAULT_APPROXIMATE_FUNCTION_PARAMS;
    }

    @Value.Default
    default boolean defaultEnableDynamicFilteringSemiJoin() {
      return CommonConstants.Broker.DEFAULT_ENABLE_DYNAMIC_FILTERING_SEMI_JOIN;
    }

    /// Whether to use physical optimizer by default.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#USE_PHYSICAL_OPTIMIZER].
    @Value.Default
    default boolean defaultUsePhysicalOptimizer() {
      return CommonConstants.Broker.DEFAULT_USE_PHYSICAL_OPTIMIZER;
    }

    /// Whether to use lite mode by default.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#USE_LITE_MODE].
    @Value.Default
    default boolean defaultUseLiteMode() {
      return CommonConstants.Broker.DEFAULT_USE_LITE_MODE;
    }

    /// Whether to run in broker by default.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#RUN_IN_BROKER].
    @Value.Default
    default boolean defaultRunInBroker() {
      return CommonConstants.Broker.DEFAULT_RUN_IN_BROKER;
    }

    /// Whether to use broker pruning by default on the physical optimizer path.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#USE_BROKER_PRUNING].
    @Value.Default
    default boolean defaultUseBrokerPruning() {
      return CommonConstants.Broker.DEFAULT_USE_BROKER_PRUNING;
    }

    /// Whether to use broker pruning by default on the logical planner (non-physical-optimizer) path.
    ///
    /// Separated from [#defaultUseBrokerPruning()] so the two planner paths can be rolled out independently.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#USE_BROKER_PRUNING].
    @Value.Default
    default boolean defaultLogicalPlannerUseBrokerPruning() {
      return CommonConstants.Broker.DEFAULT_LOGICAL_PLANNER_USE_BROKER_PRUNING;
    }

    /// Default server stage limit for lite mode queries.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#LITE_MODE_LEAF_STAGE_LIMIT].
    @Value.Default
    default int defaultLiteModeLeafStageLimit() {
      return CommonConstants.Broker.DEFAULT_LITE_MODE_LEAF_STAGE_LIMIT;
    }

    /// Default server stage limit for lite mode queries.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option
    /// [CommonConstants.Broker.Request.QueryOptionKey#LITE_MODE_LEAF_STAGE_LIMIT].
    @Value.Default
    default int defaultLiteModeLeafStageFanOutAdjustedLimit() {
      return CommonConstants.Broker.DEFAULT_LITE_MODE_LEAF_STAGE_FAN_OUT_ADJUSTED_LIMIT;
    }

    /// Default hash function to use for KeySelector data shuffling.
    ///
    /// This is treated as the default value for the broker and it is expected to be obtained from a Pinot
    /// configuration.
    /// This default value can be always overridden at query level by the query option.
    @Value.Default
    default String defaultHashFunction() {
      return CommonConstants.Broker.DEFAULT_BROKER_DEFAULT_HASH_FUNCTION;
    }

    /// Whether to enable joins when using MSE Lite mode.
    @Value.Default
    default boolean defaultLiteModeEnableJoins() {
      return CommonConstants.Broker.DEFAULT_LITE_MODE_ENABLE_JOINS;
    }

    /// Returns the list of planner rules that are disabled by default.
    @Value.Default
    default Set<String> defaultDisabledPlannerRules() {
      return CommonConstants.Broker.DEFAULT_DISABLED_RULES;
    }

    /// Returns the worker manager.
    ///
    /// This is used whenever the query needs to be executed, but can be null when the QueryEnvironment will be used
    /// just to execute some static analysis on the query like parsing it or getting the tables involved in the query.
    @Nullable
    WorkerManager getWorkerManager();

    /// See [CommonConstants.Broker#CONFIG_OF_SORT_EXCHANGE_COPY_THRESHOLD]
    @Value.Default
    default int defaultSortExchangeCopyLimit() {
      return PinotSortExchangeCopyRule.SORT_EXCHANGE_COPY.config.getFetchLimitThreshold();
    }

    /// See [CommonConstants.Broker#CONFIG_OF_SEALED_IN_LIST_THRESHOLD]. Can be overridden per query with
    /// [CommonConstants.Broker.Request.QueryOptionKey#SEALED_IN_LIST_THRESHOLD].
    @Value.Default
    default int defaultSealedInListThreshold() {
      return CommonConstants.Broker.DEFAULT_SEALED_IN_LIST_THRESHOLD;
    }

    /// See [CommonConstants.Broker#CONFIG_OF_PREFER_SELECT_ALIAS_IN_GROUP_BY]. Can be overridden per query with
    /// [CommonConstants.Broker.Request.QueryOptionKey#PREFER_SELECT_ALIAS_IN_GROUP_BY].
    @Value.Default
    default boolean defaultPreferSelectAliasInGroupBy() {
      return CommonConstants.Broker.DEFAULT_PREFER_SELECT_ALIAS_IN_GROUP_BY;
    }

    /// Whether the validator marks `BrokerMeter.QUERIES_WITH_GROUP_BY_ALIAS_SHADOWED_BY_COLUMN`. Only the broker that
    /// runs multi-stage queries turns it on. Other users of the validator, like the single-stage paths that compile a
    /// query only to check it or to get its schema, and the controller, must not change the meter.
    @Value.Default
    default boolean meterGroupByAliasShadowedByColumn() {
      return false;
    }
  }

  /// A query that have been parsed, validates, transformed into a [RelNode] and optimized with Calcite.
  ///
  /// This represents the last point where Calcite is being used. This object can then be:
  /// - Used to get the tables involved in the query (see [#getTableNames])
  /// - Used to explain the query plan (see [#explain])
  /// - Used to plan how to evaluate the query using Pinot Engine (see [#planQuery])
  ///
  /// Compiled queries are created by calling [QueryEnvironment#compile] and should be closed to release resources,
  /// including the [PlannerContext].
  /// They are also not static classes. Instead they are bound to the [QueryEnvironment] that created them.
  public class CompiledQuery implements Closeable {
    private final String _database;
    private final String _textQuery;
    private final RelRoot _relRoot;
    private final PlannerContext _plannerContext;
    private final SqlNodeAndOptions _sqlNodeAndOptions;
    private final Set<String> _tableNames;

    private CompiledQuery(String database, String textQuery, RelRoot relRoot, PlannerContext plannerContext,
        SqlNodeAndOptions sqlNodeAndOptions) {
      _database = database;
      _textQuery = textQuery;
      _relRoot = relRoot;
      _plannerContext = plannerContext;
      _sqlNodeAndOptions = sqlNodeAndOptions;
      // Important & tricky: RelToPlanNodeConverter uses thread local. Therefore we need to get the table names here
      // instead of lazily in getTableNames() method.
      _tableNames = RelToPlanNodeConverter.getTableNamesFromRelRoot(relRoot.rel);
    }

    public Set<String> getTableNames() {
      return _tableNames;
    }

    public boolean isExplain() {
      return _sqlNodeAndOptions.getSqlNode().getKind().equals(SqlKind.EXPLAIN);
    }

    public PlannerContext getPlannerContext() {
      return _plannerContext;
    }

    /// Explain the query plan.
    /// The original query must be an EXPLAIN query and way it will be explained depends on the options of the EXPLAIN
    /// query and the [QueryEnvironment.Config] used to create the [QueryEnvironment] that compiled this query.
    ///
    /// Unless the query explicitly asks for a logical plan only (`EXPLAIN PLAN WITHOUT IMPLEMENTATION`), this builds
    /// the dispatchable subplan and therefore fails wherever [#planQuery] would.
    public QueryEnvironment.QueryPlannerResult explain(long requestId,
        @Nullable AskingServerStageExplainer.OnServerExplainer onServerExplainer) {
      try {
        SqlExplain explain = (SqlExplain) _sqlNodeAndOptions.getSqlNode();

        SqlExplainFormat format = _plannerContext.getSqlExplainFormat();
        if (explain instanceof SqlPhysicalExplain) {
          // get the physical plan for query.
          DispatchableSubPlan dispatchableSubPlan = toDispatchableSubPlan(_relRoot, _plannerContext);
          return getQueryPlannerResult(_plannerContext, dispatchableSubPlan,
              PhysicalExplainPlanVisitor.explain(dispatchableSubPlan), dispatchableSubPlan.getTableNames());
        } else {
          // get the logical plan for query.
          SqlExplainLevel level =
              explain.getDetailLevel() == null ? SqlExplainLevel.DIGEST_ATTRIBUTES : explain.getDetailLevel();
          Set<String> tableNames = RelToPlanNodeConverter.getTableNamesFromRelRoot(_relRoot.rel);
          if (!explain.withImplementation()) {
            // The query explicitly asked to skip implementation planning, so render the logical plan as-is.
            return getQueryPlannerResult(_plannerContext, null, PlannerUtils.explainPlan(_relRoot.rel, format, level),
                tableNames);
          } else if (onServerExplainer == null) {
            // Build the dispatchable subplan even though only the logical plan is rendered: some planning errors are
            // raised while converting the plan or assigning workers (e.g. a `tableOptions` partition hint that
            // disagrees with the table's actual partitioning), and EXPLAIN must fail wherever execution would.
            DispatchableSubPlan dispatchableSubPlan = toDispatchableSubPlan(_relRoot, _plannerContext);
            return getQueryPlannerResult(_plannerContext, dispatchableSubPlan,
                PlannerUtils.explainPlan(_relRoot.rel, format, level), dispatchableSubPlan.getTableNames());
          } else {
            Map<String, String> options = _sqlNodeAndOptions.getOptions();
            boolean explainPlanVerbose = QueryOptionsUtils.isExplainPlanVerbose(options);

            // A map from the actual PlanNodes to the original RelNode in the logical rel tree
            TransformationTracker.ByIdentity.Builder<PlanNode, RelNode> nodeTracker =
                new TransformationTracker.ByIdentity.Builder<>();
            // Transform RelNodes into DispatchableSubPlan
            DispatchableSubPlan dispatchableSubPlan =
                toDispatchableSubPlan(_relRoot, _plannerContext, nodeTracker);

            AskingServerStageExplainer serversExplainer = new AskingServerStageExplainer(
                onServerExplainer, explainPlanVerbose, RelBuilder.create(_config));

            RelNode explainedNode = MultiStageExplainAskingServersUtils.modifyRel(_relRoot.rel,
                dispatchableSubPlan.getQueryStages(), nodeTracker, serversExplainer);

            return getQueryPlannerResult(_plannerContext, dispatchableSubPlan,
                PlannerUtils.explainPlan(explainedNode, format, level), dispatchableSubPlan.getTableNames());
          }
        }
      } catch (QueryException e) {
        throw e;
      } catch (Exception e) {
        throw new RuntimeException("Error explain query plan for: " + _textQuery, e);
      }
    }

    /// Plan the query, returning a [QueryPlannerResult] that can be then sent to the workers to execute the query.
    public QueryPlannerResult planQuery(long requestId) {
      try {
        // TODO: current code only assume one SubPlan per query, but we should support multiple SubPlans per query.
        // Each SubPlan should be able to run independently from Broker then set the results into the dependent
        // SubPlan for further processing.
        DispatchableSubPlan dispatchableSubPlan = toDispatchableSubPlan(_relRoot, _plannerContext);
        return getQueryPlannerResult(_plannerContext, dispatchableSubPlan, null, dispatchableSubPlan.getTableNames());
      } catch (QueryException e) {
        throw e;
      } catch (Throwable t) {
        throw new RuntimeException("Error composing query plan for '" + _textQuery + "': " + t.getMessage() + "'", t);
      }
    }

    @Override
    public void close() {
      _plannerContext.close();
    }

    public String getTextQuery() {
      return _textQuery;
    }

    public SqlNodeAndOptions getSqlNodeAndOptions() {
      return _sqlNodeAndOptions;
    }

    public String getDatabase() {
      return _database;
    }

    public Map<String, String> getOptions() {
      return _sqlNodeAndOptions.getOptions();
    }

    public RelRoot getRelRoot() {
      return _relRoot;
    }

    public RelNode getRelNode() {
      return _relRoot.rel;
    }
  }
}
