#include <Interpreters/InterpreterRunPlanQuery.h>

#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/PlanDocument.h>
#include <Interpreters/PlanDocumentImporter.h>
#include <Interpreters/PreparedSets.h>
#include <Parsers/ASTRunPlanQuery.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace Setting
{
    extern const SettingsBool allow_experimental_query_plan_document;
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
    const bool is_distributed = document.hasExchange();
    setExecutionMode(query_context, is_distributed);

    /// A distributed plan sends the settings of the query context to the servers that run its parts. The settings that
    /// keep the plan as written go to a copy, so such a server runs a part of this plan as it runs a part of a plan
    /// that this server made from SQL. Only this server knows that the plan is from a document.
    const auto planning_context = Context::createCopy(query_context);
    keepPlanAsWritten(planning_context, is_distributed);

    auto imported = importPlanDocument(document, planning_context);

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

BlockIO InterpreterRunPlanQuery::execute()
{
    const auto context = getContext();
    document_plan.emplace(buildPlan(query_ptr->as<ASTRunPlanQuery &>(), context));

    auto & plan = document_plan->plan;
    plan.setConcurrencyControl(context->getSettingsRef()[Setting::use_concurrency_control]);
    if (document_plan->optimization_settings.make_distributed_plan)
        convertPlansOfSets(plan, document_plan->optimization_settings);
    auto pipeline_builder = plan.buildQueryPipeline(document_plan->optimization_settings, BuildQueryPipelineSettings(context));

    BlockIO result;
    result.pipeline = QueryPipelineBuilder::getPipeline(std::move(*pipeline_builder));
    result.pipeline.setQuota(context->getQuota());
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
