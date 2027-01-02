#include <Columns/ColumnConst.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>

#include <Processors/QueryPlan/Profiling/Capture/QueryPlanLogCapture.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ExpressionElementParsers.h>

#include <DataTypes/DataTypesNumber.h>

#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Storages/IStorage.h>

#include <Analyzer/Passes/DisableParallelReplicasPass.h>
#include <Analyzer/Passes/ShardNumColumnToFunctionPass.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/QueryTreePassManager.h>
#include <Analyzer/Passes/FunctionToSubcolumnsPass.h>
#include <Analyzer/getResultColumnOrigins.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/QueryFoldedConstantsCache.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/Utils.h>

#include <Planner/findQueryForParallelReplicas.h>

#include <Core/Settings.h>

#include <Interpreters/Cache/QueryPlanCacheUtils.h>
#include <Interpreters/Context.h>
#include <Interpreters/QueryLog.h>
#include <Storages/buildQueryTreeForShard.h>

#include <Poco/Logger.h>
#include <Common/logger_useful.h>

#include <array>
#include <string_view>

namespace ProfileEvents
{
    extern const Event QueryAnalysisMicroseconds;
    extern const Event QueryPipelineBuildMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
}

namespace Setting
{
extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
extern const SettingsUInt64 automatic_parallel_replicas_mode;
extern const SettingsBool enable_case_insensitive_syntax;
extern const SettingsBool inject_random_order_for_select_without_order_by;
extern const SettingsParallelReplicasMode parallel_replicas_mode;
extern const SettingsBool use_concurrency_control;
extern const SettingsBool parallel_replicas_local_plan;
extern const SettingsString cluster_for_parallel_replicas;
extern const SettingsBool make_distributed_plan;
extern const SettingsBool query_plan_cache_allow_scalar_subqueries;
extern const SettingsBool enable_shared_storage_snapshot_in_query;
extern const SettingsBool parallel_replicas_plan_based;
extern const SettingsUInt64 query_plan_max_step_description_length;
}

namespace
{

ASTPtr createIdentifierFromColumnName(const String & column_name)
{
    Tokens tokens(column_name.data(), column_name.data() + column_name.size(), DBMS_DEFAULT_MAX_QUERY_SIZE);
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    ASTPtr res;
    Expected expected;
    ParserCompoundIdentifier().parse(pos, res, expected);
    if (!res || getIdentifierName(res) != column_name)
        return make_intrusive<ASTIdentifier>(column_name);
    return res;
}

ASTPtr normalizeAndValidateQuery(const ASTPtr & query, const Names & column_names)
{
    ASTPtr result_query;

    if (query->as<ASTSelectWithUnionQuery>() || query->as<ASTSelectQuery>())
        result_query = query;
    else if (auto * subquery = query->as<ASTSubquery>())
        result_query = subquery->children[0];
    else
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Expected ASTSelectWithUnionQuery, ASTSelectQuery or ASTSubquery. Actual {} ({})",
            query->formatForErrorMessage(), query->getID());

    if (column_names.empty())
        return result_query;

    /// The initial query the VIEW references to is wrapped here with another SELECT query to allow reading only necessary columns.
    auto select_query = make_intrusive<ASTSelectQuery>();

    auto result_table_expression_ast = make_intrusive<ASTTableExpression>();
    result_table_expression_ast->children.push_back(make_intrusive<ASTSubquery>(std::move(result_query)));
    result_table_expression_ast->subquery = result_table_expression_ast->children.back();

    auto tables_in_select_query_element_ast = make_intrusive<ASTTablesInSelectQueryElement>();
    tables_in_select_query_element_ast->children.push_back(std::move(result_table_expression_ast));
    tables_in_select_query_element_ast->table_expression = tables_in_select_query_element_ast->children.back();

    ASTPtr tables_in_select_query_ast = make_intrusive<ASTTablesInSelectQuery>();
    tables_in_select_query_ast->children.push_back(std::move(tables_in_select_query_element_ast));

    select_query->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables_in_select_query_ast));

    auto projection_expression_list_ast = make_intrusive<ASTExpressionList>();
    projection_expression_list_ast->children.reserve(column_names.size());

    for (const auto & column_name : column_names)
        projection_expression_list_ast->children.push_back(createIdentifierFromColumnName(column_name));

    select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(projection_expression_list_ast));

    return select_query;
}

/// Only `considerEnablingParallelReplicas` calls the builder, and only when the mode it reads from this same context is on.
bool needsQueryPlanWithParallelReplicasBuilder(const Context & context)
{
    return context.getAutomaticParallelReplicasMode() != 0;
}

ContextMutablePtr buildContext(const ContextPtr & context, const SelectQueryOptions & select_query_options)
{
    auto result_context = Context::createCopy(context);

    if (select_query_options.shard_num)
        result_context->addSpecialScalar(
            "_shard_num",
            Block{{DataTypeUInt32().createColumnConst(1, *select_query_options.shard_num), make_intrusive<DataTypeUInt32>(), "_shard_num"}});
    if (select_query_options.shard_count)
        result_context->addSpecialScalar(
            "_shard_count",
            Block{{DataTypeUInt32().createColumnConst(1, *select_query_options.shard_count), make_intrusive<DataTypeUInt32>(), "_shard_count"}});

    if (select_query_options.allow_compound_table_identifier_qualification)
    {
        result_context->setAllowCompoundTableIdentifierQualification(*select_query_options.allow_compound_table_identifier_qualification);
        /// A stored or resolved text (the flag is false) is read as written: switch the setting off for it.
        if (!*select_query_options.allow_compound_table_identifier_qualification
            && result_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
            result_context->setSetting("enable_case_insensitive_syntax", false);
    }

    const auto & settings = result_context->getSettingsRef();
    // If `automatic_parallel_replicas_mode` is not zero, the heuristic for automatic parallel replicas decides whether
    // `MergeTree` reads use parallel replicas: `canUseTaskBasedParallelReplicas` is false on the initiator while it is set, so
    // `enable_parallel_replicas` is not an enforcement for them. It is kept as is, because cluster engines are not
    // covered by the heuristic and still follow it (see `canReplaceClusterEngineWithClusterVariant`). Code that asks
    // whether parallel replicas are enabled uses `Context::isParallelReplicasEnabled`, which accounts for the automatic mode.
    // If parallel replicas are not enabled, the heuristic has nothing to switch to and is skipped. If they are forced, the
    // heuristic is skipped as well (see `Context::getAutomaticParallelReplicasMode`).
    if (settings[Setting::automatic_parallel_replicas_mode] != 0
        && (settings[Setting::allow_experimental_parallel_reading_from_replicas] == 0
            || Context::getAutomaticParallelReplicasMode(settings) == 0
            || settings[Setting::parallel_replicas_mode] != ParallelReplicasMode::READ_TASKS))
        result_context->setSetting("automatic_parallel_replicas_mode", Field(0));

    /// The heuristic compares the plan of this query with a plan with parallel replicas, which comes from an analysis
    /// of its own (see `buildQueryPlanForAutomaticParallelReplicas`). A nested query keeps the cache of the outer one.
    if (settings[Setting::automatic_parallel_replicas_mode] != 0 && !result_context->getQueryFoldedConstantsCache())
        result_context->setQueryFoldedConstantsCache(std::make_shared<QueryFoldedConstantsCache>());

    /// Injecting `SHUFFLE` (the setting `inject_random_order_for_select_without_order_by`) is only valid
    /// for a query processed up to the stage `Complete`: the injection wraps the query into
    /// `SELECT * FROM (...) SHUFFLE`, and if the query is planned only up to an intermediate stage
    /// (e.g. a child plan of a `Merge` table processed to `WithMergeableState` because a sibling child is
    /// `Distributed`), the plan would be cut at the level of the wrapper. Then such a child would return
    /// fully aggregated blocks without `AggregatedChunkInfo` where partially aggregated blocks are expected,
    /// failing with a logical error in `MergingAggregatedTransform`.
    if (settings[Setting::inject_random_order_for_select_without_order_by]
        && select_query_options.to_stage != QueryProcessingStage::Complete)
        result_context->setSetting("inject_random_order_for_select_without_order_by", false);

    return result_context;
}

SelectQueryOptions buildSelectQueryOptions(const SelectQueryOptions & select_query_options, const ContextPtr & context, const StoragePtr & storage)
{
    auto result = select_query_options;
    result.view_source_in_subqueries = (storage && storage == context->getViewSource()) || select_query_options.view_source_in_subqueries;
    return result;
}

template <typename... Args>
PlanWithParallelReplicas buildQueryPlanForAutomaticParallelReplicas(
    const ASTPtr & ast,
    const ContextMutablePtr & ctx,
    const SelectQueryOptions & select_options,
    const QueryTreeNodePtr & single_node_query_tree,
    const BuiltSetsByHashPtr & built_sets,
    const FindSingleNodeReadByOccurrence & find_single_node_read_by_occurrence,
    const LoggerPtr & logger,
    Args &&... interpreter_args)
{
    /// Every early return is logged, and says which kind of reason it is: the caller counts the two kinds
    /// apart, and relies on the log for the specific reason.
    /// With `enable_parallel_replicas` disabled, `buildContext` has turned the optimization off, so it never asks.
    chassert(ctx->getSettingsRef()[Setting::allow_experimental_parallel_reading_from_replicas]);
    if (!ctx->getSettingsRef()[Setting::parallel_replicas_local_plan])
    {
        LOG_TRACE(logger, "Setting 'parallel_replicas_local_plan' is disabled. Skipping building query plan with parallel replicas.");
        return PlanWithParallelReplicas{.plan = nullptr, .skip_reason = PlanWithParallelReplicas::SkipReason::Settings};
    }
    if (ctx->getSettingsRef()[Setting::cluster_for_parallel_replicas].value.empty())
    {
        LOG_TRACE(logger, "Setting 'cluster_for_parallel_replicas' is empty. Skipping building query plan with parallel replicas.");
        return PlanWithParallelReplicas{.plan = nullptr, .skip_reason = PlanWithParallelReplicas::SkipReason::Settings};
    }
    /// If the query is executed by remote*/cluster* function, the following attempt to build a plan with parallel replicas may result in exceptions
    if (ctx->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY)
    {
        LOG_TRACE(logger, "The query is a secondary query. Skipping building query plan with parallel replicas.");
        return PlanWithParallelReplicas{.plan = nullptr, .skip_reason = PlanWithParallelReplicas::SkipReason::QueryShape};
    }
    /// Every context of this plan inherits this mark. The plan is meant to use parallel replicas, so the automatic mode
    /// is off in it (`Context::getAutomaticParallelReplicasMode`). It does not analyze the primary key (see
    /// `query_plan_optimize_primary_key` below), so it does not check `force_primary_key` (`Context::forcesPrimaryKey`).
    /// The automatic mode decides with its own cost model, and the row estimate that
    /// `parallel_replicas_min_number_of_rows_per_replica` asks for is a full index analysis of the read, repeated on
    /// every build of this plan, so the planner skips the estimate here. The settings themselves stay the query's: the
    /// plan can replace the single-node plan as a whole, and what it computes must not change, such as
    /// `getSetting('automatic_parallel_replicas_mode')` in its `HAVING` or in a condition the replicas evaluate.
    ctx->setIsAutomaticParallelReplicasProbe(true);

    /// Building the plan below re-analyzes and re-plans the query from scratch, and for a query parallel
    /// replicas cannot read at all the result is the single-node plan again, recognized as such only
    /// after the fact (no read from the other replicas in it) and thrown away. Nothing about that verdict
    /// is remembered, so every execution of such a query pays for it. Ask up front instead: the
    /// eligibility rules are a walk over the query tree, and the tree is already built.
    const auto * root_query = single_node_query_tree ? single_node_query_tree->as<QueryNode>() : nullptr;
    if (root_query || (single_node_query_tree && single_node_query_tree->as<UnionNode>()))
    {
        auto eligibility_context = Context::createCopy(
            root_query ? root_query->getContext() : single_node_query_tree->as<UnionNode &>().getContext());
        /// `buildContext` cleared `enable_parallel_replicas` in this context because the automatic mode
        /// is on, and `canUseTaskBasedParallelReplicas` needs both settings back. The exact value does not
        /// matter: everything on this path only tests it against zero, and the outer one is known non-zero.
        eligibility_context->setSetting("automatic_parallel_replicas_mode", Field{0});
        eligibility_context->setSetting("enable_parallel_replicas", Field{1});

        /// The analysis below folds `now()` and the like to what the analysis of the single-node plan folded them to.
        ctx->setQueryFoldedConstantsCache(eligibility_context->getQueryFoldedConstantsCache());

        /// Adopting the plan hands its reads the index analysis of the single-node plan, which is only valid
        /// for the very snapshot it was made on, and `transplantAnalysisToAllReads` declines otherwise. Without
        /// a query-wide snapshot every plan takes its own, so the plan built here could never be adopted, and
        /// statistics collected for it in `automatic_parallel_replicas_mode = 2` would never be used.
        if (!eligibility_context->getSettingsRef()[Setting::enable_shared_storage_snapshot_in_query])
        {
            LOG_TRACE(
                logger,
                "Setting 'enable_shared_storage_snapshot_in_query' is disabled. Skipping building query plan with parallel replicas.");
            return PlanWithParallelReplicas{.plan = nullptr, .skip_reason = PlanWithParallelReplicas::SkipReason::Settings};
        }

        if (!eligibility_context->canUseParallelReplicasOnInitiator())
        {
            LOG_TRACE(logger, "Parallel replicas cannot be used for this query. Skipping building query plan with parallel replicas.");
            return PlanWithParallelReplicas{.plan = nullptr, .skip_reason = PlanWithParallelReplicas::SkipReason::Settings};
        }

        /// A correlated subquery makes `DisableParallelReplicasPass` turn parallel replicas off in the query tree of
        /// this plan. When it turns them off everywhere, the planner reads nothing with them. Plan-based parallel
        /// replicas choose the read while optimizing the plan instead, so leave that to the build.
        if (!eligibility_context->getSettingsRef()[Setting::parallel_replicas_plan_based]
            && disablesParallelReplicasInWholeTree(single_node_query_tree))
        {
            LOG_TRACE(logger, "A correlated subquery disables parallel replicas in the whole query. Skipping building query plan with parallel replicas.");
            return PlanWithParallelReplicas{.plan = nullptr, .skip_reason = PlanWithParallelReplicas::SkipReason::QueryShape};
        }

        if (!canQueryPossiblyUseParallelReplicas(single_node_query_tree, eligibility_context))
        {
            LOG_TRACE(logger, "Parallel replicas cannot read anything for this query. Skipping building query plan with parallel replicas.");
            return PlanWithParallelReplicas{.plan = nullptr, .skip_reason = PlanWithParallelReplicas::SkipReason::QueryShape};
        }
    }

    InterpreterSelectQueryAnalyzer interpreter(ast, ctx, select_options, std::forward<Args>(interpreter_args)...);

    /// This plan exists to be costed and is usually thrown away. Shipping a `GLOBAL IN` / `GLOBAL JOIN`
    /// would execute its subquery into a temporary table while the plan is built, and those rows would
    /// be discarded with it - on TPC-H q15 the probe's copy of the `revenue0` view was a third of every
    /// mark the query read. Such a plan could not be adopted anyway: it names its sets after the
    /// temporary tables that replaced the subqueries, so it never hashes equal to the single-node plan
    /// and the match that gates the cost model always fails. Do not build it.
    ///
    /// Deliberately coarse. It asks about the whole query, while only one chosen node is shipped, so
    /// a `GLOBAL IN` outside that node skips the optimization for a query it would never have
    /// materialized anything for. That costs reach - such a query would otherwise match, since only a
    /// shipped `_data_` table breaks the hash match - but the answer is not known before planning,
    /// which is what this exists to skip. Erring towards skipping loses an optimization; erring the
    /// other way pays for rows that are thrown away.
    ///
    /// This has to stay below the interpreter. The answer turns on `distributed_product_mode`,
    /// `prefer_global_in_and_join` and `parallel_replicas_prefer_local_join`, and a query carries its
    /// own `SETTINGS` for those. `QueryTreeBuilder::buildSelectExpression` applies them to the context
    /// it is handed - `ctx` - while building the tree above. Asking before that would read pre-query settings
    /// and could answer no for a query that does materialize.
    if (shippingQueryMaterializesSubqueries(interpreter.getQueryTree(), ctx))
    {
        LOG_TRACE(logger, "Shipping this query would materialize its subqueries. Skipping building a plan to cost");
        return PlanWithParallelReplicas{.plan = nullptr, .skip_reason = PlanWithParallelReplicas::SkipReason::QueryShape};
    }
    /// Taken from the trees rather than from the plans' reads: a plan may prune one of two occurrences that share
    /// an identity, and the survivor would look unique.
    auto single_node_table_occurrences = std::make_shared<TableOccurrences>(collectTableOccurrences(single_node_query_tree));
    auto replicas_table_occurrences = std::make_shared<TableOccurrences>(collectTableOccurrences(interpreter.getQueryTree()));

    auto plan = std::move(interpreter).extractQueryPlan();
    auto optimization_settings = QueryPlanOptimizationSettings(ctx);
    // We should build sets and create `CreatingSetsStep` only in the original plan. The automatic parallel replicas optimization happens before building sets,
    // so even if we decide to use the plan with parallel replicas, we will substitute it in place of the original plan and then build sets.
    optimization_settings.build_sets = false;
    // CTEs materialization should be done in the original plan, but not in the plan with parallel replicas.
    optimization_settings.materialize_ctes = false;
    // If the parallel replicas plan will be chosen, the index analysis result will be reused from the single-replica plan.
    optimization_settings.query_plan_optimize_primary_key = false;
    optimization_settings.find_single_node_read
        = std::bind_front(find_single_node_read_by_occurrence, single_node_table_occurrences, replicas_table_occurrences);
    // Depends on PK optimizations that we don't perform here
    optimization_settings.optimize_projection = false;
    optimization_settings.force_use_projection = false;
    optimization_settings.force_projection_name.clear();
    /// Adopt the sets the single-node plan already filled.
    /// Without this the same subqueries are executed a second time
    /// just to plan a candidate that might be thrown away.
    reuseBuiltSets(plan, built_sets);
    plan.optimize(optimization_settings);
    return PlanWithParallelReplicas{
        .plan = std::make_unique<QueryPlan>(std::move(plan)),
        .skip_reason = PlanWithParallelReplicas::SkipReason::None,
        .single_node_table_occurrences = std::move(single_node_table_occurrences),
        .replicas_table_occurrences = std::move(replicas_table_occurrences)};
}
}

/// Like `extractAllTableReferences`, but does not descend into the inner queries of views inlined
/// by the analyzer (`analyzer_inline_views`) into a query that is not itself inside a view:
/// they read their own tables, just like a view that is not inlined.
/// With `with_expression_subqueries`, also walks the subqueries in expressions and the children of a `TableNode`.
static bool isViewInnerQueryNode(const QueryTreeNodePtr & node)
{
    if (const auto * query_node = node->as<QueryNode>())
        return query_node->getContext()->isViewInnerQuery();
    if (const auto * union_node = node->as<UnionNode>())
        return union_node->getContext()->isViewInnerQuery();
    return false;
}

static void extractTableReferencesOutsideViews(
    const QueryTreeNodePtr & node, bool outer_is_view_inner, bool with_expression_subqueries, QueryTreeNodes & result)
{
    bool is_view_inner = isViewInnerQueryNode(node);
    if (is_view_inner && !outer_is_view_inner)
        return;

    if (node->getNodeType() == QueryTreeNodeType::TABLE)
        result.push_back(node);

    if (with_expression_subqueries)
    {
        /// Like in `extractAllTableReferences`, the arguments of a table function are not table references.
        if (node->getNodeType() == QueryTreeNodeType::TABLE_FUNCTION)
            return;

        /// Only a query or a union can enter or leave a view inner query.
        if (!node->as<QueryNode>() && !node->as<UnionNode>())
            is_view_inner = outer_is_view_inner;

        /// Also reaches the subquery of a materialized CTE, a child of its `TableNode`.
        for (const auto & child : node->getChildren())
            if (child)
                extractTableReferencesOutsideViews(child, is_view_inner, with_expression_subqueries, result);
    }
    else if (const auto * query_node = node->as<QueryNode>())
    {
        for (const auto & table_expression : extractTableExpressions(query_node->getJoinTreeNodeTyped(), /*add_array_join=*/ false, /*recursive=*/ false))
            extractTableReferencesOutsideViews(table_expression, is_view_inner, with_expression_subqueries, result);
    }
    else if (const auto * union_node = node->as<UnionNode>())
    {
        for (const auto & query : union_node->getQueries().getNodes())
            extractTableReferencesOutsideViews(query, is_view_inner, with_expression_subqueries, result);
    }
}

void replaceStorageInQueryTree(QueryTreeNodePtr & query_tree, const ContextPtr & context, const StoragePtr & storage)
{
    /// `tryResolveTableIdentifier` types every reference to the view source table outside view inner queries
    /// by the view source, not only those in the join tree, so all of them are replaced.
    bool with_expression_subqueries = storage == context->getViewSource();
    QueryTreeNodes nodes;
    extractTableReferencesOutsideViews(query_tree, isViewInnerQueryNode(query_tree), with_expression_subqueries, nodes);
    IQueryTreeNode::ReplacementMap replacement_map;

    for (auto & node : nodes)
    {
        auto & table_node = node->as<TableNode &>();

        /// Don't replace storage if table name differs
        if (table_node.getStorageID().getFullNameNotQuoted() != storage->getStorageID().getFullNameNotQuoted())
            continue;

        auto replacement_table_expression = std::make_shared<TableNode>(storage, context);
        replacement_table_expression->setAlias(node->getAlias());

        if (auto table_expression_modifiers = table_node.getTableExpressionModifiers())
            replacement_table_expression->setTableExpressionModifiers(*table_expression_modifiers);

        replacement_map.emplace(&table_node, std::move(replacement_table_expression));
    }
    query_tree = query_tree->cloneAndReplace(replacement_map);
}

StoragePtr getViewSourceIfRead(const ContextPtr & context, bool reads_view_source)
{
    return reads_view_source && !context->isViewInnerQuery() ? context->getViewSource() : nullptr;
}

/// The plan steps captured the query tree node contexts by pointer at build time, so the
/// distributed-to-local fallback must flip the setting in place on those same objects
/// as some optimization steps (Second-pass index analysis) read settings directly from the context tree.
static void tweakSettingsForStreamingQuery(const ContextMutablePtr & context, const QueryTreeNodePtr & query_tree)
{
    for (const auto & node : extractAllTableReferences(query_tree))
    {
        const auto & table_node = node->as<TableNode &>();
        if (auto modifiers = table_node.getTableExpressionModifiers(); modifiers && modifiers->hasStream())
        {
            context->setSetting("output_format_pretty_squash_consecutive_ms", Field{UInt64{0}});
            context->setSetting("output_format_pretty_squash_max_wait_ms", Field{UInt64{0}});
            return;
        }
    }
}

/// The optimization passes can remove the evidence that a plan depends on a value frozen during
/// analysis: `IfConstantConditionPass` replaces `if(currentRequestURL IN (''), a, b)` with the selected
/// branch and drops the folded condition together with its source expression. So the eligibility of a
/// cacheable logical plan is decided on the resolved tree, before the optimizations, and recorded in
/// the collector that `executeQuery` checks before it stores the plan. This covers the query itself
/// and the bodies of the views expanded while it is planned, which are analyzed through this function
/// too. The collector of storage identities is set only while a cacheable logical plan is being built.
static void markQueryTreeIneligibleForPlanCacheIfNeeded(
    const QueryTreeNodePtr & query_tree, const SelectQueryOptions & select_query_options, const ContextPtr & context)
{
    if (!select_query_options.cacheable_logical_plan)
        return;

    if (auto identities = context->getPlanCacheStorageIdentities();
        identities
        && !queryTreeIsEligibleForPlanCache(
            query_tree, context, context->getSettingsRef()[Setting::query_plan_cache_allow_scalar_subqueries]))
        identities->markIneligible();
}

static QueryTreeNodePtr buildQueryTreeAndRunPasses(const ASTPtr & query,
    const SelectQueryOptions & select_query_options,
    const ContextPtr & context,
    const StoragePtr & storage,
    ResultColumnOrigins & result_column_origins)
{
    ProfileEventTimeIncrement<Microseconds> analysis_time_watch(ProfileEvents::QueryAnalysisMicroseconds);

    /// The text of a query; stored SQL that comes here (a view body) is marked in the context.
    auto query_tree = buildQueryTree(query, context);

    /// We should not apply any query tree level optimizations on shards
    /// because it can lead to a changed header.
    const bool only_resolve = select_query_options.ignore_ast_optimizations
        || select_query_options.is_create_view
        || context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY;

    QueryTreePassManager query_tree_pass_manager(context);
    /// Only this analysis swaps the view source in, so only it may analyze the view source table without data.
    addQueryTreeResolvePasses(
        query_tree_pass_manager,
        select_query_options.only_analyze,
        select_query_options.positional_arguments_already_resolved,
        storage && storage == context->getViewSource() ? storage : nullptr,
        select_query_options.view_source_in_subqueries,
        /*allow_compound_table_identifier_qualification=*/ true,
        /*header_must_not_change=*/ only_resolve);

    /// Collect origins before optimization. A rewrite can turn an expression with no origin into a column.
    query_tree_pass_manager.runOnlyResolve(query_tree);
    result_column_origins = getResultColumnOrigins(query_tree);

    if (only_resolve)
    {
        /// Shards of distributed queries (and `StorageMerge` child plans built via `is_local_plan_for_distributed_query`)
        /// run only the resolve passes, and the outer table cannot rewrite functions to subcolumns because it does not
        /// know the underlying tables' schema and indexes. Rewrites inside WHERE/PREWHERE do not change the header, so
        /// they are applied here. Skip parallel-replica secondary queries (the initiator already ran the full pass
        /// against its replica) and serialized logical plans (`build_logical_plan`), including those built while
        /// handling a nested `SECONDARY_QUERY`, because the builder only sees its local copy of the table rather than
        /// the target shard's metadata.
        bool is_query_on_shard = !context->getClientInfo().collaborate_with_initiator
            && !select_query_options.build_logical_plan
            && (context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY
                || select_query_options.is_local_plan_for_distributed_query);

        if (is_query_on_shard && !select_query_options.is_create_view)
        {
            QueryTreePassManager function_to_subcolumns_pass_manager(context);
            function_to_subcolumns_pass_manager.addPass(std::make_unique<FunctionToSubcolumnsPass>(/*only_filter_clauses=*/ true));
            function_to_subcolumns_pass_manager.run(query_tree);
        }

        /// Not an optimization: a shard plans view bodies the initiator never analyzed, so this pass has not run on them.
        DisableParallelReplicasPass{}.run(query_tree, context);
        /// Not an optimization either, for the same reason: a view body inlined here (`analyzer_inline_views`) may read `_shard_num`
        /// of a `Distributed` table, which must become `shardNum` before the query is sent to the shards, whose tables do not have it.
        ShardNumColumnToFunctionPass{}.run(query_tree, context);
    }
    else
    {
        /// The plan cache eligibility is checked on the resolved tree, before the optimizations rewrite it.
        markQueryTreeIneligibleForPlanCacheIfNeeded(query_tree, select_query_options, context);
        addQueryTreeOptimizationPasses(query_tree_pass_manager, query_tree);
        query_tree_pass_manager.runFrom(query_tree, QueryTreePassManager::resolve_passes_count);
    }

    if (storage)
        replaceStorageInQueryTree(query_tree, context, storage);

    return query_tree;
}


InterpreterSelectQueryAnalyzer::InterpreterSelectQueryAnalyzer(
    const ASTPtr & query_,
    const ContextPtr & context_,
    const SelectQueryOptions & select_query_options_,
    const Names & column_names,
    const ActionsDAG * post_filter_)
    : query(normalizeAndValidateQuery(query_, column_names))
    , context(buildContext(context_, select_query_options_))
    , select_query_options(buildSelectQueryOptions(select_query_options_, context_, nullptr /*storage*/))
    , query_tree(buildQueryTreeAndRunPasses(query, select_query_options, context, nullptr /*storage*/, result_column_origins))
    , planner(query_tree, select_query_options, post_filter_)
{
    if (needsQueryPlanWithParallelReplicasBuilder(*context))
        // Copy over the original `context_`, not the one adjusted by `buildContext`: the builder applies its own adjustments.
        query_plan_with_parallel_replicas_builder =
            [ast = query_->clone(),
             ctx = Context::createCopy(context_),
             select_options = select_query_options_,
             single_node_tree = query_tree,
             column_names](const BuiltSetsByHashPtr & built_sets, const FindSingleNodeReadByOccurrence & find_single_node_read_by_occurrence, const LoggerPtr & logger)
            { return buildQueryPlanForAutomaticParallelReplicas(ast, ctx, select_options, single_node_tree, built_sets, find_single_node_read_by_occurrence, logger, column_names); };
    tweakSettingsForStreamingQuery(context, query_tree);
}

InterpreterSelectQueryAnalyzer::InterpreterSelectQueryAnalyzer(
    const ASTPtr & query_,
    const ContextPtr & context_,
    const SelectQueryOptions & select_query_options_,
    const StoragePtr & storage_,
    const Names & column_names)
    : query(normalizeAndValidateQuery(query_, column_names))
    , context(buildContext(context_, select_query_options_))
    , select_query_options(buildSelectQueryOptions(select_query_options_, context_, storage_))
    , query_tree(buildQueryTreeAndRunPasses(query, select_query_options, context, storage_, result_column_origins))
    , planner(query_tree, select_query_options)
{
    if (needsQueryPlanWithParallelReplicasBuilder(*context))
        // Copy over the original `context_`, not the one adjusted by `buildContext`: the builder applies its own adjustments.
        query_plan_with_parallel_replicas_builder =
            [ast = query_->clone(),
             ctx = Context::createCopy(context_),
             storage = storage_,
             select_options = select_query_options_,
             single_node_tree = query_tree,
             column_names](const BuiltSetsByHashPtr & built_sets, const FindSingleNodeReadByOccurrence & find_single_node_read_by_occurrence, const LoggerPtr & logger)
            { return buildQueryPlanForAutomaticParallelReplicas(ast, ctx, select_options, single_node_tree, built_sets, find_single_node_read_by_occurrence, logger, storage, column_names); };
    tweakSettingsForStreamingQuery(context, query_tree);
}

InterpreterSelectQueryAnalyzer::InterpreterSelectQueryAnalyzer(
    const QueryTreeNodePtr & query_tree_, const ContextPtr & context_, const SelectQueryOptions & select_query_options_)
    : query(query_tree_->toAST())
    , context(buildContext(context_, select_query_options_))
    , select_query_options(select_query_options_)
    , query_tree(query_tree_)
    , planner(query_tree_, select_query_options)
{
    if (needsQueryPlanWithParallelReplicasBuilder(*context))
        // Copy over the original `context_`, not the one adjusted by `buildContext`: the builder applies its own adjustments.
        // `tree` is cloned because `toAST` below feeds a separate interpreter, while
        // `single_node_tree` must stay the very tree the single-node plan was built from: it is the
        // one carrying the query's own `SETTINGS` clause, which is what the eligibility check reads.
        query_plan_with_parallel_replicas_builder =
            [tree = query_tree_->clone(),
             ctx = Context::createCopy(context_),
             select_options = SelectQueryOptions(select_query_options_).positionalArgumentsAlreadyResolved(),
             single_node_tree = query_tree](const BuiltSetsByHashPtr & built_sets, const FindSingleNodeReadByOccurrence & find_single_node_read_by_occurrence, const LoggerPtr & logger)
            { return buildQueryPlanForAutomaticParallelReplicas(tree->toAST(), ctx, select_options, single_node_tree, built_sets, find_single_node_read_by_occurrence, logger); };
    tweakSettingsForStreamingQuery(context, query_tree);
}

SharedHeader InterpreterSelectQueryAnalyzer::getSampleBlock(const ASTPtr & query,
    const ContextPtr & context,
    const SelectQueryOptions & select_query_options)
{
    auto select_query_options_copy = select_query_options;
    select_query_options_copy.only_analyze = true;
    InterpreterSelectQueryAnalyzer interpreter(query, context, select_query_options_copy);

    return interpreter.getSampleBlock();
}

std::pair<SharedHeader, PlannerContextPtr> InterpreterSelectQueryAnalyzer::getSampleBlockAndPlannerContext(const QueryTreeNodePtr & query_tree,
    const ContextPtr & context,
    const SelectQueryOptions & select_query_options)
{
    auto select_query_options_copy = select_query_options;
    select_query_options_copy.only_analyze = true;
    InterpreterSelectQueryAnalyzer interpreter(query_tree, context, select_query_options_copy);

    return interpreter.getSampleBlockAndPlannerContext();
}

SharedHeader InterpreterSelectQueryAnalyzer::getSampleBlock(const QueryTreeNodePtr & query_tree,
    const ContextPtr & context,
    const SelectQueryOptions & select_query_options)
{
    return getSampleBlockAndPlannerContext(query_tree, context, select_query_options).first;
}

SharedHeader InterpreterSelectQueryAnalyzer::getSampleBlock()
{
    planner.buildQueryPlanIfNeeded();
    return planner.getQueryPlan().getCurrentHeader();
}

std::pair<SharedHeader, PlannerContextPtr> InterpreterSelectQueryAnalyzer::getSampleBlockAndPlannerContext()
{
    planner.buildQueryPlanIfNeeded();
    return {planner.getQueryPlan().getCurrentHeader(), planner.getPlannerContext()};
}

BlockIO InterpreterSelectQueryAnalyzer::execute()
{
    auto pipeline_builder = buildQueryPipeline();

    BlockIO result;
    result.pipeline = QueryPipelineBuilder::getPipeline(std::move(pipeline_builder));

    if (!select_query_options.ignore_quota && select_query_options.to_stage == QueryProcessingStage::Complete)
        result.pipeline.setQuota(context->getQuota());
    result.pipeline.setNormalizedQueryHash(context->getNormalizedQueryHash());

    return result;
}

QueryPlan & InterpreterSelectQueryAnalyzer::getQueryPlan()
{
    planner.buildQueryPlanIfNeeded();
    return planner.getQueryPlan();
}

QueryPlan && InterpreterSelectQueryAnalyzer::extractQueryPlan() &&
{
    planner.buildQueryPlanIfNeeded();
    return std::move(planner).extractQueryPlan();
}

void InterpreterSelectQueryAnalyzer::applyDistributedPlanFallbackIfNeeded()
{
    if (!context->getSettingsRef()[Setting::make_distributed_plan])
        return;

    planner.buildQueryPlanIfNeeded();
    auto & query_plan = planner.getQueryPlan();

    /// The interpreter context is a different object from the root query node's; later settings
    /// snapshots are built from it, so it follows the decision too. The query-tree node contexts
    /// were registered by the planners that built the plan (`extendQueryContextAndStoragesLifetime`).
    query_plan.addDistributedPlanDecisionContext(context);

    QueryPlanOptimizationSettings probe_settings(context);
    query_plan.applyDistributedPlanFallbackToLocal(probe_settings);
}

QueryPipelineBuilder InterpreterSelectQueryAnalyzer::buildQueryPipeline(const QueryPlanCallback & after_plan_optimization, QuerySnapshotParticipantPtr query_snapshot_participant)
{
    planner.buildQueryPlanIfNeeded();
    auto & query_plan = planner.getQueryPlan();

    /// Decide the distributed-to-local fallback before the settings snapshots below, so they
    /// carry the decision.
    applyDistributedPlanFallbackIfNeeded();

    QueryPlanOptimizationSettings optimization_settings(context);
    optimization_settings.query_plan_with_parallel_replicas_builder = query_plan_with_parallel_replicas_builder;

    BuildQueryPipelineSettings build_pipeline_settings(context);
    build_pipeline_settings.query_snapshot_participant = std::move(query_snapshot_participant);

    query_plan.setConcurrencyControl(context->getSettingsRef()[Setting::use_concurrency_control]);

    /// Cutting the descriptions to length makes every step resize its own, so it is done only when
    /// something is going to read them.
    if (plan_log_capture)
        optimization_settings.max_step_description_length = context->getSettingsRef()[Setting::query_plan_max_step_description_length];

    /// Optimize the plan up front so its cost is attributed to QueryPlanOptimizeMicroseconds.
    /// Otherwise buildQueryPipeline would optimize internally and QueryPipelineBuildMicroseconds
    /// would double-count the optimization phase.
    query_plan.optimize(optimization_settings);

    if (after_plan_optimization)
        after_plan_optimization(query_plan, optimization_settings);

    ProfileEventTimeIncrement<Microseconds> pipeline_build_time_watch(ProfileEvents::QueryPipelineBuildMicroseconds);
    return std::move(*query_plan.buildQueryPipeline(
        optimization_settings, build_pipeline_settings, /*do_optimize=*/false, plan_log_capture.get()));
}

void InterpreterSelectQueryAnalyzer::addStorageLimits(const StorageLimitsList & storage_limits)
{
    planner.addStorageLimits(storage_limits);
}

void registerInterpreterSelectQueryAnalyzer(InterpreterFactory & factory);
void registerInterpreterSelectQueryAnalyzer(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterSelectQueryAnalyzer>(args.query, args.context, args.options);
    };
    factory.registerInterpreter("InterpreterSelectQueryAnalyzer", create_fn);
}

}
