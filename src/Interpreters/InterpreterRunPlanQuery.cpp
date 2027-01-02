#include <Interpreters/InterpreterRunPlanQuery.h>

#include <Analyzer/QueryFoldedConstantsCache.h>
#include <Analyzer/Utils.h>
#include <Columns/ColumnNullable.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/PlanDocument.h>
#include <Interpreters/PlanDocumentImporter.h>
#include <Interpreters/PreparedSets.h>
#include <Parsers/ASTRunPlanQuery.h>
#include <Processors/Chunk.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistributedPlanSets.h>
#include <Processors/QueryPlan/ExtremesStep.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_RESULT_OF_SCALAR_SUBQUERY;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsString additional_result_filter;
    extern const SettingsBool allow_experimental_query_plan_document;
    extern const SettingsBool extremes;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsBool use_concurrency_control;
}

namespace
{

/// The passes that change the operators or their order are off for the plan of a document on one node. The passes that
/// choose how one operator works stay as the session has them, such as reading in the order of the table.
QueryPlanOptimizationSettings settingsThatKeepOperators(const ContextPtr & context)
{
    QueryPlanOptimizationSettings settings(context);
    settings.make_distributed_plan = false;
    settings.optimize_plan = false;
    settings.remove_redundant_sorting = false;
    settings.query_plan_optimize_join_order_limit = 0;
    settings.join_swap_table = false;
    settings.enable_join_runtime_filters = false;
    settings.propagate_predicate_across_join = false;
    settings.optimize_projection = false;
    settings.optimize_lazy_materialization = false;
    settings.optimize_lazy_final = false;
    settings.try_use_vector_search = false;
    settings.push_limit_by_into_sort = false;
    settings.reuse_storage_ordering_for_window_functions = false;
    settings.use_shuffle_for_order_by_rand = false;
    /// A node that is an input of more than one node saves its rows for them. Without this each of them would get a
    /// copy of the plan of the node, so the node would run more than one time.
    settings.correlated_subqueries_use_in_memory_buffer = true;
    return settings;
}

/// `planning_context` is only for the planning of the nodes on this server.
ContextMutablePtr makePlanningContext(const ContextPtr & query_context)
{
    auto planning_context = Context::createCopy(query_context);
    /// The rows of a node are not the result of the query, as the rows of a subquery are not.
    updateContextForSubqueryExecution(planning_context);
    /// A `join` node is a join, and an `aggregate` node reads its input.
    planning_context->setSetting("rewrite_in_to_join", Field(false));
    planning_context->setSetting("optimize_trivial_count_query", Field(false));
    /// See `PlanDocumentResultSettings`.
    planning_context->setSetting("additional_result_filter", Field(""));
    return planning_context;
}

/// Calls `action` for the plans of the sets of `plan`, and then for `plan`.
template <typename Action>
void forEachPlan(QueryPlan & plan, const Action & action)
{
    if (const auto * sets_step = typeid_cast<const DelayedCreatingSetsStep *>(plan.getRootNode()->step.get()))
    {
        for (const auto & set : sets_step->getSets())
        {
            /// A set that the index analysis of a read has filled already has no plan any more.
            if (auto * plan_of_set = set->getQueryPlan())
                forEachPlan(*plan_of_set, action);
            else if (!set->get())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A set of a plan document has no plan and no rows");
        }
    }
    action(plan);
}

QueryPipeline buildPipeline(PlanDocumentQueryPlan & document_plan, const ContextPtr & context)
{
    auto & plan = document_plan.plan;
    const auto & optimization_settings = document_plan.optimization_settings;
    plan.setConcurrencyControl(context->getSettingsRef()[Setting::use_concurrency_control]);

    if (document_plan.is_distributed)
    {
        /// The exchanges of the document are in the plan already, so no optimization pass sees the plan. Each node of the
        /// cluster optimizes its part, as it does with a part of the plan of a query in SQL.
        forEachPlan(plan, [&](QueryPlan & current_plan) { cutPlanWithExchanges(current_plan, optimization_settings); });
        /// An exchange does not carry the extremes, so this server finds them in the rows that it gets from the cluster.
        if (document_plan.needs_extremes_after_cut)
            plan.addStep(std::make_unique<ExtremesStep>(plan.getCurrentHeader()));
    }
    else
        plan.optimize(optimization_settings);

    auto pipeline_settings = optimization_settings;
    pipeline_settings.make_distributed_plan = false;
    auto pipeline_builder = plan.buildQueryPipeline(pipeline_settings, BuildQueryPipelineSettings(context), /*do_optimize=*/ false);

    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*pipeline_builder));
    /// The rows that the plan reads use the quota of the query. A quota can have counters for each query pattern,
    /// and the plan of a scalar is a part of the query, so its rows go to the counters of the pattern of the query.
    pipeline.setQuota(context->getQuota());
    pipeline.setNormalizedQueryHash(context->getNormalizedQueryHash());
    return pipeline;
}

/// Runs the plan of a scalar and returns its value. The rules are the ones of a scalar subquery of a query in SQL:
/// one row gives the value, no rows give `NULL`, and the type of the value can have `NULL` when that is possible.
Block pullScalar(QueryPipeline & pipeline, const String & scalar_id, const ContextPtr & context)
{
    /// The query counts the rows that the plan of the scalar reads, and its limits and its cancel stop this plan too.
    pipeline.setProgressCallback(context->getProgressCallback());
    pipeline.setProcessListElement(context->getProcessListElement());

    PullingAsyncPipelineExecutor executor(pipeline);
    /// Without this a cancel from the client would wait until the plan of the scalar ends: the query sends no rows
    /// yet, so nothing else reads the packets of the client.
    if (auto is_cancelled = context->getQueryContext()->getInteractiveCancelCallback())
        executor.setCancelCallback(
            std::move(is_cancelled), std::max(UInt64(100), context->getSettingsRef()[Setting::interactive_delay] / 1000));

    const auto & header = executor.getHeader();
    if (header.columns() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Plan document: the plan of the scalar '{}' returns {} columns: {}. It must return one column",
            scalar_id, header.columns(), fmt::join(header.getNames(), ", "));

    Chunk row;
    while (row.getNumRows() == 0 && executor.pull(row))
    {
    }
    Chunk next_rows;
    while (row.getNumRows() == 1 && next_rows.getNumRows() == 0 && executor.pull(next_rows))
    {
    }
    if (row.getNumRows() > 1 || next_rows.getNumRows() != 0)
        throw Exception(ErrorCodes::INCORRECT_RESULT_OF_SCALAR_SUBQUERY,
            "Plan document: the plan of the scalar '{}' returned more than one row", scalar_id);

    const bool has_row = row.getNumRows() == 1;
    auto value = has_row ? materializeBlock(header.cloneWithColumns(row.detachColumns())) : header.cloneEmpty();
    auto & column = value.getByPosition(0);
    if (!canContainNull(*column.type) && removeLowCardinality(column.type)->canBeInsideNullable())
    {
        column.type = makeNullableOrLowCardinalityNullable(removeSimpleAggregateFunction(column.type));
        column.column = makeNullableOrLowCardinalityNullable(column.column);
    }
    if (!has_row)
    {
        if (!canContainNull(*column.type))
            throw Exception(ErrorCodes::INCORRECT_RESULT_OF_SCALAR_SUBQUERY,
                "Plan document: the plan of the scalar '{}' returned no rows, and its type {} cannot have `NULL`",
                scalar_id, column.type->getName());

        auto null_column = column.type->createColumn();
        null_column->insert(Null());
        column.column = std::move(null_column);
    }
    return value;
}

PlanDocumentQueryPlan buildPlanOf(
    const PlanDocument & document, const String & root_id, PlanDocumentResultSettings result_settings, const ContextMutablePtr & query_context);

/// Runs the plan of each scalar that the nodes of `plan` name and gives its value to the query, before these nodes are
/// planned. The server does the same for the scalar subqueries of a query in SQL while it analyzes the query.
void evaluateScalars(const PlanDocument & document, const PlanDocument & plan, const ContextMutablePtr & query_context)
{
    const auto context_with_values = query_context->getQueryContext();
    for (const auto & node : plan.nodes)
    {
        for (const auto & scalar_id : node.scalars)
        {
            const auto name = planDocumentScalarName(scalar_id);
            /// Not `hasScalar`: a value under this name that the client sent is not the value of the plan.
            if (context_with_values->hasComputedScalar(name))
                continue;

            /// The plan of a scalar chooses for itself how it runs: on one node or as a distributed plan.
            const auto scalar_context = Context::createCopy(query_context);
            auto scalar_plan = buildPlanOf(document, scalar_id, /*result_settings=*/ {}, scalar_context);
            auto pipeline = buildPipeline(scalar_plan, scalar_context);
            context_with_values->addScalar(name, pullScalar(pipeline, scalar_id, scalar_context));
        }
    }
}

/// Builds the plan with the root node `root_id`: the plan of the result of the document, or the plan of a scalar.
PlanDocumentQueryPlan buildPlanOf(
    const PlanDocument & document, const String & root_id, PlanDocumentResultSettings result_settings, const ContextMutablePtr & query_context)
{
    const auto plan_document = document.planOf(root_id);
    evaluateScalars(document, plan_document, query_context);

    const bool is_distributed = plan_document.hasExchange();
    /// The settings of the query are the ones of a query in SQL that runs in the same way, so they say nothing about a
    /// document to a server that gets a part of the plan.
    query_context->setSetting("make_distributed_plan", Field(is_distributed));
    /// Parallel replicas would replace a read or an aggregation of the document with other operators.
    query_context->setSetting("enable_parallel_replicas", Field(0));
    query_context->setSetting("automatic_parallel_replicas_mode", Field(0));

    const bool needs_extremes_after_cut = is_distributed && result_settings.extremes;
    if (needs_extremes_after_cut)
        result_settings.extremes = false;
    /// The extremes are the ones of the rows before the filter, and here the filter is in the plan before it is cut.
    if (needs_extremes_after_cut && !result_settings.additional_result_filter.empty())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Plan document: the document has exchange nodes, so the settings `extremes` and `additional_result_filter` cannot be used together");

    PlanDocumentQueryPlan result{
        .plan = importPlanDocument(plan_document, makePlanningContext(query_context), result_settings),
        .optimization_settings = is_distributed ? QueryPlanOptimizationSettings(query_context) : settingsThatKeepOperators(query_context),
        .is_distributed = is_distributed,
        .needs_extremes_after_cut = needs_extremes_after_cut};
    /// A run on one node would not be the plan of the document.
    result.optimization_settings.distributed_plan_fallback_to_local_execution = false;
    return result;
}

}

InterpreterRunPlanQuery::InterpreterRunPlanQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_)
    : WithMutableContext(context_)
    , query_ptr(query_ptr_)
{
}

PlanDocumentQueryPlan InterpreterRunPlanQuery::buildPlan(const ASTRunPlanQuery & query, const ContextMutablePtr & query_context)
{
    if (!query_context->getSettingsRef()[Setting::allow_experimental_query_plan_document])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The `RUN PLAN` query is experimental. Set `allow_experimental_query_plan_document` to use it");

    /// The server analyzes each node on its own. Without a common cache `now()` in two nodes could have two values.
    if (!query_context->getQueryFoldedConstantsCache())
        query_context->setQueryFoldedConstantsCache(std::make_shared<QueryFoldedConstantsCache>());

    const auto document = PlanDocument::parse(query.getPlanDocument());
    const auto & settings = query_context->getSettingsRef();
    const PlanDocumentResultSettings result_settings{
        .additional_result_filter = settings[Setting::additional_result_filter], .extremes = settings[Setting::extremes]};
    return buildPlanOf(document, document.nodes[document.result].id, result_settings, query_context);
}

BlockIO InterpreterRunPlanQuery::execute()
{
    document_plan.emplace(buildPlan(query_ptr->as<ASTRunPlanQuery &>(), getContext()));

    BlockIO result;
    result.pipeline = buildPipeline(*document_plan, getContext());
    return result;
}

void registerInterpreterRunPlanQuery(InterpreterFactory & factory);
void registerInterpreterRunPlanQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterRunPlanQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterRunPlanQuery", create_fn);
}

}
