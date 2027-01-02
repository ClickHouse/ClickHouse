#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Common/typeid_cast.h>


namespace DB::QueryPlanOptimizations
{

void requestBlockHintsForAggregation(QueryPlan::Node & node)
{
    const auto * aggregating = typeid_cast<const AggregatingStep *>(node.step.get());
    if (!aggregating || !aggregating->getSettings().use_key_range_hints || node.children.size() != 1)
        return;

    /// The hints are about the keys: an aggregation without keys has nothing to look at in them.
    if (aggregating->getDescription().keys.empty())
        return;

    /// A hint is about a column that the table read returns (see `ChunkHints`), so it is of use only if the
    /// column reaches the aggregation as it is or without some of its rows. The hints hold the columns,
    /// so they are not attached to the chunks of the other reads: nothing would look at them there.
    const QueryPlan::Node * child = node.children.front();
    while (child->children.size() == 1
        && (typeid_cast<const ExpressionStep *>(child->step.get()) || typeid_cast<const FilterStep *>(child->step.get())))
        child = child->children.front();

    if (auto * reading = typeid_cast<ReadFromMergeTree *>(child->step.get()))
        reading->requestBlockHints();
}

}
