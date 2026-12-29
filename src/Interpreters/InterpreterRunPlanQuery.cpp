#include <Interpreters/InterpreterRunPlanQuery.h>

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
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsBool allow_experimental_query_plan_document;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsBool use_concurrency_control;
}

namespace
{

/// The passes that move, join, add or remove operators. A plan document gives the operators and their order, so
/// these passes are off for it. The passes that only choose how one operator works stay as the session has them:
/// the move of conditions to `PREWHERE`, the use of indexes, reading in the order of the table.
constexpr std::pair<std::string_view, bool> settings_that_keep_plan_as_written[] = {
    {"query_plan_remove_redundant_sorting", false},
    {"query_plan_remove_redundant_distinct", false},
    {"query_plan_lift_up_array_join", false},
    {"query_plan_lift_up_union", false},
    {"query_plan_push_down_limit", false},
    {"query_plan_push_limit_by_into_sort", false},
    {"query_plan_split_filter", false},
    {"query_plan_merge_filters", false},
    {"query_plan_filter_push_down", false},
    {"query_plan_filter_push_down_below_limit_by", false},
    {"query_plan_propagate_predicate_across_join", false},
    {"query_plan_fuse_filter_into_array_join", false},
    {"query_plan_push_down_volume_reducing_functions", false},
    {"query_plan_execute_functions_after_sorting", false},
    {"query_plan_reuse_storage_ordering_for_window_functions", false},
    {"query_plan_convert_outer_join_to_inner_join", false},
    {"query_plan_convert_join_to_in", false},
    {"rewrite_in_to_join", false},
    {"query_plan_convert_any_join_to_semi_or_anti_join", false},
    {"query_plan_short_circuit_constant_false_join", false},
    {"query_plan_remove_unused_joins", false},
    {"query_plan_merge_filter_into_join_condition", false},
    {"query_plan_merge_expression_into_join", false},
    {"query_plan_replace_always_true_filter", false},
    {"use_join_disjunctions_push_down", false},
    {"enable_join_runtime_filters", false},
    {"query_plan_aggregation_bucket_top_k", false},
    {"query_plan_aggregation_having_prefilter", false},
    {"enable_group_by_top_k_optimization", false},
    {"query_plan_top_k_through_join", false},
    {"query_plan_top_k_through_array_join", false},
    {"query_plan_try_use_vector_search", false},
    {"query_plan_use_shuffle_for_order_by_rand", false},
    {"query_plan_optimize_lazy_materialization", false},
    {"query_plan_optimize_lazy_final", false},
    {"optimize_min_max_from_files", false},
    {"optimize_use_projections", false},
    {"optimize_trivial_count_query", false},
};

/// Chooses how the query runs: on one node or as a distributed plan. A query in SQL that runs in the same way has
/// the same settings, so they say nothing about a document to a server that gets a part of the plan.
void setExecutionMode(const ContextMutablePtr & query_context, bool is_distributed)
{
    /// A document without exchanges is a plan for one node. A document with exchanges runs as a distributed plan
    /// or not at all: a silent run on one node would not be the plan of the document.
    query_context->setSetting("make_distributed_plan", Field(is_distributed));
    if (is_distributed)
        query_context->setSetting("enable_cascades_optimizer", Field(true));
}

/// `planning_context` is only for the planning of the document on this server.
void keepPlanAsWritten(const ContextMutablePtr & planning_context, bool is_distributed)
{
    for (const auto & [name, value] : settings_that_keep_plan_as_written)
        planning_context->setSetting(name, Field(value));

    /// A name in an expression of a node is a column of the node's input. Without this, a column that the node
    /// returns under the same name would be used, as in the `SELECT` list of a query.
    planning_context->setSetting("prefer_column_name_to_alias", Field(true));

    /// The order of the joins and the side of each input are the ones of the document.
    planning_context->setSetting("query_plan_optimize_join_order_limit", Field(UInt64(0)));
    planning_context->setSetting("query_plan_join_swap_table", Field("false"));

    if (is_distributed)
    {
        planning_context->setSetting("distributed_plan_fallback_to_local_execution", Field(false));
        /// This pass moves and removes exchanges after the optimizer has put them where the document has them.
        planning_context->setSetting("distributed_plan_optimize_exchanges", Field(false));
        /// Sends a runtime filter of the document from the stage that makes it to the other stages that apply it.
        planning_context->setSetting("distributed_plan_join_runtime_filters", Field(true));
    }
    else
    {
        /// A node that is an input of more than one node saves its rows for them. Without this setting each of
        /// them would get a copy of the plan of the node, so the node would run more than one time.
        planning_context->setSetting("correlated_subqueries_use_in_memory_buffer", Field(true));
    }
}

/// Makes the distributed plan of each set of `IN` that `plan` uses, with the optimizer settings of the document.
/// The query would make these plans with settings that do not have the shape of the document, so the optimizer
/// would choose the exchanges of a set's plan. It leaves a plan alone that is a distributed plan already.
/// The importer puts the sets of a plan in a step at its root. The plan of a set can use other sets, and a set is
/// filled when a plan that uses it is optimized, so the plans of those sets are made first.
void convertPlansOfSets(QueryPlan & plan, const QueryPlanOptimizationSettings & optimization_settings)
{
    const auto * sets_step = typeid_cast<const DelayedCreatingSetsStep *>(plan.getRootNode()->step.get());
    if (!sets_step)
        return;

    for (const auto & set : sets_step->getSets())
    {
        if (!set->getQueryPlan())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A set of a plan document has no plan");

        auto & plan_of_set = *set->getQueryPlan();
        convertPlansOfSets(plan_of_set, optimization_settings);

        auto settings_of_set = optimization_settings;
        plan_of_set.applyDistributedPlanFallbackToLocal(settings_of_set);
        plan_of_set.optimize(settings_of_set);
        plan_of_set.convertToDistributed(settings_of_set);
    }
}

QueryPipeline buildPipeline(PlanDocumentQueryPlan & document_plan, const ContextPtr & context)
{
    auto & plan = document_plan.plan;
    plan.setConcurrencyControl(context->getSettingsRef()[Setting::use_concurrency_control]);
    if (document_plan.optimization_settings.make_distributed_plan)
        convertPlansOfSets(plan, document_plan.optimization_settings);
    auto pipeline_builder = plan.buildQueryPipeline(document_plan.optimization_settings, BuildQueryPipelineSettings(context));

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

PlanDocumentQueryPlan buildPlanOf(const PlanDocument & document, const String & root_id, const ContextMutablePtr & query_context);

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
            auto scalar_plan = buildPlanOf(document, scalar_id, scalar_context);
            auto pipeline = buildPipeline(scalar_plan, scalar_context);
            context_with_values->addScalar(name, pullScalar(pipeline, scalar_id, scalar_context));
        }
    }
}

/// Builds the plan with the root node `root_id`: the plan of the result of the document, or the plan of a scalar.
PlanDocumentQueryPlan buildPlanOf(const PlanDocument & document, const String & root_id, const ContextMutablePtr & query_context)
{
    const auto plan_document = document.planOf(root_id);
    evaluateScalars(document, plan_document, query_context);

    const bool is_distributed = plan_document.hasExchange();
    setExecutionMode(query_context, is_distributed);

    /// A distributed plan sends the settings of the query context to the servers that run its parts. The settings that
    /// keep the plan as written go to a copy, so such a server runs a part of this plan as it runs a part of a plan
    /// that this server made from SQL. Only this server knows that the plan is from a document.
    const auto planning_context = Context::createCopy(query_context);
    keepPlanAsWritten(planning_context, is_distributed);

    auto imported = importPlanDocument(plan_document, planning_context);

    PlanDocumentQueryPlan result{
        .plan = std::move(imported.plan), .optimization_settings = QueryPlanOptimizationSettings(planning_context)};
    if (is_distributed)
    {
        /// The optimizer finds the nodes of the document by the steps of this plan, so on this server no pass
        /// may replace a step before the optimizer runs. The workers apply these passes to their parts of the plan.
        auto & optimization_settings = result.optimization_settings;
        optimization_settings.plan_shape = std::move(imported.shape);
        optimization_settings.optimize_plan = false;
        optimization_settings.merge_expressions = false;
        optimization_settings.remove_unused_columns = false;
        optimization_settings.optimize_prewhere = false;
        optimization_settings.optimize_prewhere_after_pushdown = false;
        optimization_settings.try_use_top_k_optimization = false;
        optimization_settings.direct_read_from_text_index = false;
    }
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

    const auto document = PlanDocument::parse(query.getPlanDocument());
    return buildPlanOf(document, document.nodes[document.result].id, query_context);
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
