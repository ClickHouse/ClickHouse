#include <Interpreters/Context.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/PreparedSets.h>
#include <Parsers/IAST.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/DistributedPlanSets.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/StreamInQueryResultCacheStep.h>
#include <Core/Settings.h>
#include <Common/Exception.h>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 max_rows_to_transfer;
}

namespace
{

String describeSet(const FutureSetFromSubquery & future_set)
{
    if (auto ast = future_set.getSourceAST())
        return ast->formatForErrorMessage();
    const auto hash = future_set.getHash();
    return fmt::format("with hash {}_{}", hash.low64, hash.high64);
}

}


std::optional<PreformattedMessage> getReasonSetsCannotBeShipped(const DelayedCreatingSetsStep & step)
{
    for (const auto & future_set : step.getSets())
    {
        if (future_set && future_set->hasExternalTable())
            return PreformattedMessage::create(
                "make_distributed_plan does not support sets backed by an external table (`GLOBAL IN` / `GLOBAL JOIN`): "
                "IN-subquery {}",
                describeSet(*future_set));
    }
    return std::nullopt;
}

PreparedSets::Subqueries extractSetsForDistributedPlan(QueryPlan::Node *& root)
{
    PreparedSets::Subqueries sets;

    /// `DelayedCreatingSetsStep` is a transparent placeholder (its output header equals its input
    /// header), so after its sets are taken the node is spliced out of the tree.
    auto take_sets_and_splice_out = [&](QueryPlan::Node *& slot)
    {
        while (auto * delayed = typeid_cast<DelayedCreatingSetsStep *>(slot->step.get()))
        {
            auto step_sets = delayed->detachSets();
            std::move(step_sets.begin(), step_sets.end(), std::back_inserter(sets));
            slot = slot->children.front();
        }
    };

    take_sets_and_splice_out(root);

    VectorWithMemoryTracking<QueryPlan::Node *> stack;
    stack.push_back(root);
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        for (auto & child : node->children)
        {
            take_sets_and_splice_out(child);
            stack.push_back(child);
        }

        /// Some steps own whole subplans (e.g. `ReadFromMerge` children). The root node of such
        /// a subplan cannot be removed from here, so only its sets are taken out; an emptied
        /// `DelayedCreatingSetsStep` does nothing and the serializer skips it.
        for (auto * child_plan : node->step->getChildPlans(/*for_explain=*/ false))
        {
            auto * child_root = child_plan ? child_plan->getRootNode() : nullptr;
            if (!child_root)
                continue;
            if (auto * delayed = typeid_cast<DelayedCreatingSetsStep *>(child_root->step.get()))
            {
                auto step_sets = delayed->detachSets();
                std::move(step_sets.begin(), step_sets.end(), std::back_inserter(sets));
            }
            stack.push_back(child_root);
        }
    }

    return sets;
}

bool optimizeSetSourceForDistributedPlan(
    QueryPlan & source_plan, const ContextPtr & context, QueryPlanOptimizationSettings & optimization_settings)
{
    /// A source with a step that cannot be serialized for remote execution (e.g. a read from a
    /// table function) builds the set locally on the initiator instead of failing the query.
    /// `StreamInQueryResultCacheStep` is not serializable either, but it is a removable pass-through:
    /// `convertToDistributed` drops every such step before the plan is split into fragments,
    /// and keeps them when it takes the local fallback. Rejecting the whole source because of it
    /// would stop a cacheable `IN` subquery from distributing its set source at all.
    const auto ignore_query_result_cache_write = [](const IQueryPlanStep & step)
    {
        return typeid_cast<const StreamInQueryResultCacheStep *>(&step) != nullptr;
    };
    if (findNonSerializableStep(source_plan.getRootNode(), ignore_query_result_cache_write))
        return false;

    /// The row limit makes an over-limit set fail during the build. The byte limit is not
    /// checked here: `DistinctStep` would measure its hash table rather than the shipped
    /// values, so task serialization checks it against the actual columns. A truncated set
    /// would change results, so the mode is throw.
    const auto & settings = context->getSettingsRef();
    /// Default-constructed step settings: this internal `DISTINCT` must not depend on the user's `DISTINCT`
    /// limits or spill to disk; only the transfer limit applies.
    DistinctStep::Settings distinct_settings;
    distinct_settings.set_size_limits = SizeLimits(settings[Setting::max_rows_to_transfer], 0, OverflowMode::THROW);

    auto header = source_plan.getCurrentHeader();
    source_plan.addStep(
        std::make_unique<DistinctStep>(header, std::move(distinct_settings), 0, header->getNames(), /*pre_distinct_=*/false));

    /// An unsupported set source (e.g. `WITH TOTALS` inside the subquery) builds the set locally
    /// on the initiator; the flipped settings also tell the caller to skip the conversion.
    source_plan.applyDistributedPlanFallbackToLocal(optimization_settings);
    source_plan.optimize(optimization_settings);
    return optimization_settings.make_distributed_plan;
}

void preparePlanWithExchanges(QueryPlan & plan, QueryPlanOptimizationSettings & optimization_settings)
{
    /// A run on one node would not be the plan that the exchanges describe.
    optimization_settings.distributed_plan_fallback_to_local_execution = false;
    plan.applyDistributedPlanFallbackToLocal(optimization_settings);
    plan.materializeConstantsOfSetOperations();
}

void cutPlanWithExchanges(QueryPlan & plan, QueryPlanOptimizationSettings optimization_settings)
{
    preparePlanWithExchanges(plan, optimization_settings);
    plan.convertToDistributed(optimization_settings);
}

void convertSetSourceForDistributedPlan(QueryPlan & source_plan, const ContextPtr & context)
{
    QueryPlanOptimizationSettings optimization_settings(context);
    if (QueryPlanOptimizations::hasExchange(*source_plan.getRootNode()))
    {
        cutPlanWithExchanges(source_plan, optimization_settings);
        return;
    }
    if (optimizeSetSourceForDistributedPlan(source_plan, context, optimization_settings))
        source_plan.convertToDistributed(optimization_settings);
}

}
