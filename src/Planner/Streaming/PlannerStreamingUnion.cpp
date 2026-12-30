#include <Planner/Streaming/PlannerStreamingUnion.h>

#include <Planner/CollectMaterializedCTE.h>
#include <Planner/Utils.h>

#include <Analyzer/UnionNode.h>

#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/UnionStep.h>

#include <Interpreters/Context.h>
#include <Interpreters/getEffectiveMaxThreads.h>

#include <Core/Settings.h>

#include <ranges>

namespace DB
{

namespace Setting
{
    extern const SettingsBool use_variant_as_common_type;
}

namespace
{

SharedHeaders getHeaders(const VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> & query_plans)
{
    return query_plans
        | std::views::transform([](const auto & query_plan) { return query_plan->getCurrentHeader(); })
        | std::ranges::to<SharedHeaders>();
}

void addUnionDistinctStep(QueryPlan & query_plan, const Settings & settings)
{
    auto distinct_step = std::make_unique<DistinctStep>(
        query_plan.getCurrentHeader(),
        DistinctStep::Settings(settings),
        /*limit_hint=*/ 0,
        query_plan.getCurrentHeader()->getNames(),
        /*pre_distinct=*/ false);

    query_plan.addStep(std::move(distinct_step));
}

}

void buildStreamingUnionPlan(
    QueryPlan & query_plan,
    VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> query_plans,
    const QueryTreeNodePtr & query_tree,
    const PlannerContextPtr & planner_context,
    const SelectQueryOptions & select_query_options)
{
    const auto & union_node = query_tree->as<UnionNode &>();
    const auto query_context = planner_context->getQueryContext();
    const auto & settings = query_context->getSettingsRef();
    const auto union_mode = union_node.getUnionMode();

    auto headers = getHeaders(query_plans);
    const auto common_header = buildCommonHeaderForUnion(headers, union_mode, union_node.getContext()->getSettingsRef()[Setting::use_variant_as_common_type]);
    addConvertingToCommonHeaderActionsIfNeeded(query_plans, common_header, headers, query_context);

    auto union_step = std::make_unique<UnionStep>(std::move(headers), getEffectiveMaxThreads(*query_context), /*allow_narrowing=*/ false);
    query_plan.unitePlans(std::move(union_step), std::move(query_plans));

    if (union_mode == SelectUnionMode::UNION_DISTINCT)
        addUnionDistinctStep(query_plan, settings);

    if (!select_query_options.only_analyze && !select_query_options.build_logical_plan)
        addBuildSubqueriesForMaterializedCTEsIfNeeded(query_plan, select_query_options, collectMaterializedCTEs(query_tree, select_query_options));
}

}
