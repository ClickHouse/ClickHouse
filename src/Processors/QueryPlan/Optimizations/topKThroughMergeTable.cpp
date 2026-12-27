#include <Core/SortDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/StorageMerge.h>
#include <Common/typeid_cast.h>

namespace DB::QueryPlanOptimizations
{

/// The top-n of a `Merge` table is among the top-n of its tables. A table which keeps only its top-n reads the columns which
/// are not sort keys lazily, for these rows only.
///
/// This runs after `optimizeReadInOrder`: a sort which is still a full one does not read the tables in order.
void pushTopKIntoMergeTable(QueryPlan::Node & node, const QueryPlanOptimizationSettings & settings)
{
    if (!settings.optimize_lazy_materialization)
        return;

    const auto * limit_step = typeid_cast<const LimitStep *>(node.step.get());
    if (!limit_step || node.children.size() != 1)
        return;

    /// `WITH TIES` needs all rows equal to the last one, `WITH TOTALS` and `exact_rows_before_limit` need all rows.
    if (limit_step->withTies() || limit_step->alwaysReadTillEnd())
        return;

    const size_t limit = limit_step->getLimitForSorting();
    if (limit == 0)
        return;

    const auto * sort_node = node.children.front();
    const auto * sort_step = typeid_cast<const SortingStep *>(sort_node->step.get());
    if (!sort_step || sort_node->children.size() != 1)
        return;

    if (sort_step->getType() != SortingStep::Type::Full || sort_step->hasPartitions() || sort_step->hasLimitByHint())
        return;

    /// `max_rows_to_sort` and `max_bytes_to_sort` are for the rows of all tables together.
    if (sort_step->getSettings().size_limits.hasLimits())
        return;

    /// The sort keys are computed from the columns of the read.
    auto * read_node = sort_node->children.front();
    const auto expressions = mergeExpressionsAboveLimit(read_node);
    if (!expressions)
        return;

    if (auto * merge = typeid_cast<ReadFromMerge *>(read_node->step.get()))
        merge->pushTopK(*expressions, sort_step->getSortDescription(), limit, sort_step->getSettings(), settings.max_limit_for_lazy_materialization);
}

}
