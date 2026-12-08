#include <memory>
#include <ranges>
#include <Columns/ColumnConst.h>
#include <Columns/FilterDescription.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/BlocksMarshallingStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ExtremesStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Common/typeid_cast.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::QueryPlanOptimizations
{

bool addPlansForSets(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan & root_plan, QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    auto * delayed = typeid_cast<DelayedCreatingSetsStep *>(node.step.get());
    if (!delayed)
        return false;

    auto plans = DelayedCreatingSetsStep::makePlansForSets(std::move(*delayed), optimization_settings);
    node.children.reserve(1 + plans.size());

    SharedHeaders input_headers;
    input_headers.reserve(1 + plans.size());
    input_headers.push_back(node.children.front()->step->getOutputHeader());

    for (const auto & plan : plans)
    {
        input_headers.push_back(plan->getCurrentHeader());
        node.children.push_back(plan->getRootNode());
        auto [add_nodes, add_resources] = QueryPlan::detachNodesAndResources(std::move(*plan));
        nodes.splice(nodes.end(), std::move(add_nodes));
        root_plan.addResources(std::move(add_resources));
    }

    auto creating_sets = std::make_unique<CreatingSetsStep>(std::move(input_headers));
    creating_sets->setStepDescription("Create sets before main query execution");
    node.step = std::move(creating_sets);
    return true;
}

namespace
{

/// Whether no row of `node` is ever read: `node` is an always-false filter or a `LIMIT` that takes no row,
/// below a chain of steps that only pass rows through, or a `UNION` of such inputs. The inputs that are never read
/// are replaced by `ReadNothingStep`, so their sets, materialized CTEs and tables are not needed.
/// A bare `ReadNothingStep` (e.g. of a table with no parts) is not a cut: the query still builds the sets of such
/// a scope, as `EXPLAIN WHATIF` relies on to find a recursive CTE in them. A scope cut before keeps its filter or
/// `LIMIT` above the `ReadNothingStep`, so it is found again.
bool cutAlwaysEmptyInput(QueryPlan::Node * current, QueryPlan::Nodes & nodes)
{
    while (true)
    {
        if (typeid_cast<const UnionStep *>(current->step.get()))
        {
            bool all_empty = true;
            for (auto * child : current->children)
                all_empty &= cutAlwaysEmptyInput(child, nodes);
            return all_empty;
        }

        if (current->children.size() != 1)
            return false;

        bool is_cut = false;
        if (const auto * filter = typeid_cast<const FilterStep *>(current->step.get()))
        {
            const auto * filter_node = filter->getExpression().tryFindInOutputs(filter->getFilterColumnName());
            is_cut = filter_node && filter_node->column && isColumnConst(*filter_node->column)
                && ConstantFilterDescription(*filter_node->column).always_false;
        }
        /// Unless it reads till end (for totals or `exact_rows_before_limit`), `LIMIT 0` reads no row of its input.
        else if (const auto * limit = typeid_cast<const LimitStep *>(current->step.get()))
        {
            if (limit->getLimitWithOffset() != 0 || limit->alwaysReadTillEnd())
                return false;
            is_cut = true;
        }
        else if (!typeid_cast<const ExpressionStep *>(current->step.get())
            && !typeid_cast<const DelayedCreatingSetsStep *>(current->step.get())
            && !typeid_cast<const DelayedMaterializingCTEsStep *>(current->step.get())
            && !typeid_cast<const ExtremesStep *>(current->step.get())
            && !typeid_cast<const BlocksMarshallingStep *>(current->step.get()))
            return false;

        if (!is_cut)
        {
            current = current->children.front();
            continue;
        }

        auto *& input = current->children.front();
        if (canProduceTotals(*input))
            return false;

        if (!typeid_cast<const ReadNothingStep *>(input->step.get()))
        {
            auto & empty_node = nodes.emplace_back();
            empty_node.step = std::make_unique<ReadNothingStep>(input->step->getOutputHeader());
            input = &empty_node;
        }
        return true;
    }
}

}

/// The sets of a `DelayedCreatingSetsStep` are used only below it, and no row reaches the steps above an
/// always-false filter or a `LIMIT` that takes no row, so none of its sets is needed.
void removeSetsOfAlwaysFalseScope(QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    auto * delayed = typeid_cast<DelayedCreatingSetsStep *>(node.step.get());
    if (!delayed || delayed->getSets().empty() || node.children.size() != 1)
        return;

    if (cutAlwaysEmptyInput(node.children.front(), nodes))
        std::ignore = delayed->detachSets();
}

namespace
{

/// Whether `node` is an always-false filter or a `LIMIT` that takes no row, so no row of its input is ever read.
bool isAlwaysEmptyScopeCut(const QueryPlan::Node & node)
{
    if (node.children.size() != 1 || canProduceTotals(*node.children.front()))
        return false;

    if (const auto * filter = typeid_cast<const FilterStep *>(node.step.get()))
    {
        const auto * filter_node = filter->getExpression().tryFindInOutputs(filter->getFilterColumnName());
        return filter_node && filter_node->column && isColumnConst(*filter_node->column)
            && ConstantFilterDescription(*filter_node->column).always_false;
    }

    /// Unless it reads till end (for totals or `exact_rows_before_limit`), `LIMIT 0` reads no row of its input.
    if (const auto * limit = typeid_cast<const LimitStep *>(node.step.get()))
        return limit->getLimitWithOffset() == 0 && !limit->alwaysReadTillEnd();

    return false;
}

/// Whether a source below `node` can be read: a source that is not below an always-false filter or a `LIMIT 0`.
/// The inputs of every step are checked, so that a CTE read only from such scopes, e.g. from both sides of a `JOIN`
/// or from the inputs of aggregations, is not calculated. The sets and the materialized CTEs of the steps below
/// may read a CTE, so a step that has them counts as a source.
bool canReadSources(const QueryPlan::Node & node)
{
    if (isAlwaysEmptyScopeCut(node))
        return false;

    if (node.children.empty())
        return !typeid_cast<const ReadNothingStep *>(node.step.get());

    if (const auto * delayed_sets = typeid_cast<const DelayedCreatingSetsStep *>(node.step.get()); delayed_sets && !delayed_sets->getSets().empty())
        return true;
    if (const auto * delayed_ctes = typeid_cast<const DelayedMaterializingCTEsStep *>(node.step.get()); delayed_ctes && delayed_ctes->hasCTEs())
        return true;
    if (typeid_cast<const CreatingSetsStep *>(node.step.get()) || typeid_cast<const MaterializingCTEsStep *>(node.step.get()))
        return true;

    return std::ranges::any_of(node.children, [](const QueryPlan::Node * child) { return canReadSources(*child); });
}

/// Replace the input of each always-false filter and `LIMIT 0` below `node` by `ReadNothingStep`.
void cutAlwaysEmptyScopes(QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    if (isAlwaysEmptyScopeCut(node))
    {
        auto *& input = node.children.front();
        if (!typeid_cast<const ReadNothingStep *>(input->step.get()))
        {
            auto & empty_node = nodes.emplace_back();
            empty_node.step = std::make_unique<ReadNothingStep>(input->step->getOutputHeader());
            input = &empty_node;
        }
        return;
    }

    for (auto * child : node.children)
        cutAlwaysEmptyScopes(*child, nodes);
}

}

/// The same for the materialized CTEs of a `DelayedMaterializingCTEsStep`: they are read only below it, so a CTE
/// is not calculated when the query discards all of its rows (e.g. `LIMIT 0`), as when the CTE is inlined.
void removeMaterializedCTEsOfAlwaysFalseScope(QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    auto * delayed = typeid_cast<DelayedMaterializingCTEsStep *>(node.step.get());
    if (!delayed || !delayed->hasCTEs() || node.children.size() != 1)
        return;

    if (canReadSources(*node.children.front()))
        return;

    /// The reads of the CTEs are below the cuts, they must not be executed without the CTEs.
    cutAlwaysEmptyScopes(*node.children.front(), nodes);
    delayed->detachCTEs();
}

void removeMaterializedCTEsOfAlwaysFalseScopes(QueryPlan::Node & root, QueryPlan::Nodes & nodes)
{
    /// Children first: a nested step that keeps its CTEs makes the scope of an enclosing step not empty.
    VectorWithMemoryTracking<QueryPlan::Node *> stack{&root};
    VectorWithMemoryTracking<QueryPlan::Node *> nodes_to_process;
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();

        nodes_to_process.push_back(node);
        for (auto * child : node->children)
            stack.push_back(child);
    }

    for (auto * node : nodes_to_process | std::views::reverse)
        removeMaterializedCTEsOfAlwaysFalseScope(*node, nodes);
}

}
