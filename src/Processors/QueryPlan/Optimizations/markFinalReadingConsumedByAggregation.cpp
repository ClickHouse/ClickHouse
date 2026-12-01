#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <QueryPipeline/SizeLimits.h>
#include <Common/typeid_cast.h>

namespace DB::QueryPlanOptimizations
{

void markFinalReadingConsumedByAggregation(const Stack & stack)
{
    auto * reading = typeid_cast<ReadFromMergeTree *>(stack.back().node->step.get());
    if (!reading || !reading->isQueryWithFinal())
        return;

    for (size_t i = stack.size() - 1; i > 0;)
    {
        --i;
        const IQueryPlanStep * step = stack[i].node->step.get();
        if (const auto * aggregating = typeid_cast<const AggregatingStep *>(step))
        {
            const auto & params = aggregating->getParams();
            if (!params.max_rows_to_group_by || params.group_by_overflow_mode != OverflowMode::BREAK)
                reading->setOutputReadTillEnd();
            return;
        }

        if (!typeid_cast<const FilterStep *>(step) && !typeid_cast<const ExpressionStep *>(step))
            return;
    }
}

}
