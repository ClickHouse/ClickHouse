#pragma once

#include <memory>

namespace DB
{

class AggregatingStep;
class MergingAggregatedStep;

namespace QueryPlanOptimizations
{

struct TwoPhaseAggregation
{
    /// Takes the rows and returns the states of the groups that it sees.
    std::unique_ptr<AggregatingStep> partial;
    /// Takes the states and returns what the aggregation in one phase returns.
    std::unique_ptr<MergingAggregatedStep> merge;
};

/// Splits an aggregation into two phases, so that they can run in different tasks with an exchange between them.
/// `memory_efficient` merges the states by one bucket of groups at a time. The states must then come to the merge in
/// the order of the buckets. The merge has no support for that with grouping sets, so it ignores the flag for them.
TwoPhaseAggregation splitAggregation(const AggregatingStep & aggregating, bool memory_efficient);

}

}
