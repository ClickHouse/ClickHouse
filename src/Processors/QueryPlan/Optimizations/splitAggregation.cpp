#include <Processors/QueryPlan/Optimizations/splitAggregation.h>

#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>

#include <fmt/format.h>

namespace DB
{

namespace QueryPlanOptimizations
{

TwoPhaseAggregation splitAggregation(const AggregatingStep & aggregating, bool memory_efficient)
{
    TwoPhaseAggregation result;
    const bool is_merge_memory_efficient = memory_efficient && !aggregating.isGroupingSets();

    auto partial = aggregating.clone();
    result.partial.reset(static_cast<AggregatingStep *>(partial.release()));
    result.partial->setFinal(false);
    /// Without the order of the buckets the memory-efficient merge would return some groups two times.
    result.partial->setShouldProduceResultsInBucketOrder(is_merge_memory_efficient);
    result.partial->setStepDescription(fmt::format("Partial: {}", aggregating.getStepDescription()), 200);

    result.merge = MergingAggregatedStep::makeForPartialStates(
        aggregating,
        result.partial->getOutputHeader(),
        is_merge_memory_efficient,
        aggregating.shouldProduceResultsInBucketOrder(),
        aggregating.usingMemoryBoundMerging());
    result.merge->setStepDescription(fmt::format("Merge: {}", aggregating.getStepDescription()), 200);
    return result;
}

}

}
