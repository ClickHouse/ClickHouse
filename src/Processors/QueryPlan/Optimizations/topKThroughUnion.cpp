#include <Core/SortDescription.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Common/typeid_cast.h>

#include <algorithm>

namespace DB::QueryPlanOptimizations
{

/// The top-n of a union is among the top-n of its branches. A branch which keeps its top-n reads the columns which are
/// not sort keys lazily, for these rows only. A union read in order is left to `optimizeReadInOrder`.
size_t tryTopKThroughUnion(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    auto * limit_step = typeid_cast<LimitStep *>(parent_node->step.get());
    if (!limit_step)
        return 0;

    /// `WITH TIES` needs all rows equal to the last one, `WITH TOTALS` and `exact_rows_before_limit` need all rows
    if (limit_step->withTies() || limit_step->alwaysReadTillEnd())
        return 0;

    if (parent_node->children.size() != 1)
        return 0;

    auto * sort_node = parent_node->children.front();
    auto * sort_step = typeid_cast<SortingStep *>(sort_node->step.get());
    if (!sort_step)
        return 0;

    /// a limit below a partitioned sort is not the top-n of a partition
    if (sort_step->getType() != SortingStep::Type::Full || sort_step->hasPartitions() || sort_step->hasLimitByHint())
        return 0;

    if (sort_node->children.size() != 1)
        return 0;

    SortDescription description = sort_step->getSortDescription();
    QueryPlan::Node * union_node = sort_node->children.front();
    if (!peelPassThroughExpressions(union_node, description))
        return 0;

    if (!typeid_cast<UnionStep *>(union_node->step.get()))
        return 0;

    const size_t n = limit_step->getLimitForSorting();
    if (n == 0)
        return 0;

    for (auto * branch : union_node->children)
    {
        const auto & branch_header = branch->step->getOutputHeader();
        if (!std::ranges::all_of(description, [&](const auto & column) { return branch_header->has(column.column_name); }))
            return 0;

        /// the merge of the branches read in order skips the rows of a branch which are past the top-n of the others
        if (shouldSkipTopKAboveMergeTreeInput(*branch, *sort_step, description, n, settings))
            return 0;
    }

    bool pushed = false;
    for (auto *& branch : union_node->children)
    {
        /// pushed already, or the branch returns at most n rows anyway, also below the projection of a subquery
        const QueryPlan::Node * branch_top = branch;
        while (branch_top->children.size() == 1)
        {
            const auto * expression = typeid_cast<const ExpressionStep *>(branch_top->step.get());
            if (!expression || expression->getExpression().hasArrayJoin())
                break;
            branch_top = branch_top->children.front();
        }
        if (const auto * branch_limit = typeid_cast<const LimitStep *>(branch_top->step.get());
            branch_limit && !branch_limit->withTies() && branch_limit->getLimitForSorting() <= n)
            continue;

        auto & branch_sort_node = nodes.emplace_back();
        branch_sort_node.step = std::make_unique<SortingStep>(branch->step->getOutputHeader(), description, n, sort_step->getSettings());
        branch_sort_node.step->setStepDescription(*sort_step);
        branch_sort_node.children = {branch};

        auto & branch_limit_node = nodes.emplace_back();
        branch_limit_node.step = std::make_unique<LimitStep>(branch_sort_node.step->getOutputHeader(), n, 0);
        branch_limit_node.children = {&branch_sort_node};

        branch = &branch_limit_node;
        pushed = true;
    }

    if (!pushed)
        return 0;

    /// optimize again down to the sorts in the branches
    size_t depth = 3;
    for (const auto * node = parent_node; node != union_node; node = node->children.front())
        ++depth;
    return depth;
}

}
