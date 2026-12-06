#include <Processors/QueryPlan/ReadFromRemotePlanStep.h>

#include <Core/Settings.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/LimitStep.h>

#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsUInt64 query_plan_max_step_description_length;
}

ReadFromRemotePlanStep::ReadFromRemotePlanStep(
    QueryPlanPtr inner_plan_,
    ClusterPtr cluster_,
    String cluster_name_,
    ContextMutablePtr remote_context_,
    StorageID main_table_,
    ASTPtr table_func_ptr_,
    ASTPtr query_for_logging_,
    std::shared_ptr<const StorageLimitsList> storage_limits_,
    std::shared_ptr<const QueryPlanOptimizationSettings> pushdown_settings_,
    LoggerPtr log_)
    : ISourceStep(inner_plan_->getCurrentHeader())
    , inner_plan(std::move(inner_plan_))
    , cluster(std::move(cluster_))
    , cluster_name(std::move(cluster_name_))
    , remote_context(std::move(remote_context_))
    , main_table(std::move(main_table_))
    , table_func_ptr(std::move(table_func_ptr_))
    , query_for_logging(std::move(query_for_logging_))
    , storage_limits(std::move(storage_limits_))
    , pushdown_settings(std::move(pushdown_settings_))
    , log(log_)
{
    setStepDescription(
        fmt::format("Cluster: {}, shards: {}", cluster_name, cluster->getShardCount()),
        remote_context->getSettingsRef()[Setting::query_plan_max_step_description_length]);
}

void ReadFromRemotePlanStep::initializePipeline(QueryPipelineBuilder &, const BuildQueryPipelineSettings &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "{} shouldn't be called", __PRETTY_FUNCTION__);
}

void ReadFromRemotePlanStep::absorbStep(QueryPlanStepPtr step)
{
    inner_plan->addStep(std::move(step));
    output_header = inner_plan->getCurrentHeader();
}

void ReadFromRemotePlanStep::setDistributedTopKCoordination(UInt64 limit, SortDescription sort_description)
{
    limit_copied = true;
    distributed_top_k_coordination = DistributedTopKCoordination{
        .limit = limit,
        .sort_description = std::move(sort_description),
    };
}

void ReadFromRemotePlanStep::absorbLimitCopy(const LimitStep & limit_step)
{
    /// A zero shard limit means no limit or overflow.
    const size_t shard_limit = limit_step.getLimitForSorting();
    chassert(shard_limit != 0);
    auto step = std::make_unique<LimitStep>(
        inner_plan->getCurrentHeader(),
        shard_limit,
        /* offset_= */ 0,
        /* always_read_till_end_= */ false,
        /* with_ties_= */ false,
        /* description_= */ SortDescription{});
    step->markAsShardLimit();
    inner_plan->addStep(std::move(step));
    limit_copied = true;
}

QueryPlanRawPtrs ReadFromRemotePlanStep::getChildPlans(bool /*for_explain*/)
{
    if (!inner_plan)
        return {};

    return {inner_plan.get()};
}

QueryPlanPtr ReadFromRemotePlanStep::extractInnerPlan()
{
    chassert(inner_plan);

    auto plan = std::move(inner_plan);
    inner_plan.reset();
    return plan;
}

static ITransformingStep::Traits getRemotePlanScopeBoundaryTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = true,
        },
        {
            .preserves_number_of_rows = true,
        }
    };
}

RemotePlanScopeBoundaryStep::RemotePlanScopeBoundaryStep(const SharedHeader & input_header_)
    : ITransformingStep(input_header_, input_header_, getRemotePlanScopeBoundaryTraits())
{
}

void addRemotePlanScopeBoundaryIfNeeded(QueryPlan & plan)
{
    if (!plan.isInitialized() || plan.isCompleted())
        return;

    VectorWithMemoryTracking<QueryPlan::Node *> stack = {plan.getRootNode()};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();

        const auto * step = node->step.get();
        /// A nested subquery has already sealed the placeholders below it.
        if (typeid_cast<const RemotePlanScopeBoundaryStep *>(step))
            continue;

        if (typeid_cast<const ReadFromRemotePlanStep *>(step))
        {
            plan.addStep(std::make_unique<RemotePlanScopeBoundaryStep>(plan.getCurrentHeader()));
            return;
        }

        for (auto * child : node->children)
            stack.push_back(child);
    }
}

}
