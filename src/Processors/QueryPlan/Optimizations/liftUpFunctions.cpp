#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/Exception.h>
#include <DataTypes/IDataType.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}
}

namespace
{

const DB::SharedHeader & getChildOutputHeader(DB::QueryPlan::Node & node)
{
    if (node.children.size() != 1)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Node \"{}\" is expected to have only one child.", node.step->getName());
    return node.children.front()->step->getOutputHeader();
}

}

namespace DB::QueryPlanOptimizations
{

/// This is a check that nodes columns does not have the same name
/// This is ok for DAG, but may introduce a bug in a SotringStep cause columns are selected by name.
static bool areNodesConvertableToBlock(const ActionsDAG::NodeRawConstPtrs & nodes)
{
    UnorderedSetWithMemoryTracking<std::string_view> names;
    for (const auto & node : nodes)
    {
        if (!names.emplace(node->result_name).second)
            return false;
    }

    return true;
}

size_t tryExecuteFunctionsAfterSorting(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    if (parent_node->children.size() != 1)
        return 0;

    QueryPlan::Node * child_node = parent_node->children.front();

    auto & parent_step = parent_node->step;
    auto & child_step = child_node->step;
    auto * sorting_step = typeid_cast<SortingStep *>(parent_step.get());
    auto * expression_step = typeid_cast<ExpressionStep *>(child_step.get());

    if (!sorting_step || !expression_step)
        return 0;

    // Filling step position should be preserved
    if (!child_node->children.empty())
        if (typeid_cast<FillingStep *>(child_node->children.front()->step.get()))
            return 0;

    NameSet sort_columns;
    for (const auto & col : sorting_step->getSortDescription())
        sort_columns.insert(col.column_name);

    /// Check that all sorting columns are present in the expression's outputs.
    /// They may be missing if the plan was transformed by another optimization
    /// (e.g. `convertJoinToIn` can introduce qualified column names like `ty.c0`
    /// that are not in the expression DAG).
    const auto & expression = expression_step->getExpression();
    {
        NameSet output_names;
        for (const auto * output : expression.getOutputs())
            output_names.insert(output->result_name);
        for (const auto & sort_column : sort_columns)
            if (!output_names.contains(sort_column))
                return 0;
    }

    /// `tryPushDownVolumeReducingFunction` moves these functions below the `SortingStep` so that
    /// the sort carries their fixed-size result instead of the wide argument. Keeping them below
    /// the sort here prevents the two optimizations from moving the same nodes in opposite
    /// directions forever. The rest of the DAG is still lifted, preserving the previous behavior
    /// for unsupported overloads and mixed expressions.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> functions_to_keep_below;
    if (settings.push_down_volume_reducing_functions)
    {
        ActionsDAG::NodeRawConstPtrs sort_column_nodes;
        for (const auto & sort_column : sort_columns)
            sort_column_nodes.push_back(expression.tryFindInOutputs(sort_column));
        functions_to_keep_below = collectVolumeReducingFunctionsToKeepBelow(expression, sort_column_nodes, /*is_filter=*/ false);
    }

    /// A function that depends on the other rows, such as `rowNumberInAllBlocks`, must see them in the order before the sort.
    /// A short-circuit function above it, such as `if`, stays below too: it may calculate it only on some of the rows.
    VectorWithMemoryTracking<const ActionsDAG::Node *> stack;
    for (const auto & node : expression.getNodes())
        if (hasRowDependentFunctions(node))
            stack.push_back(&node);

    if (!stack.empty())
    {
        UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, VectorWithMemoryTracking<const ActionsDAG::Node *>> parents;
        for (const auto & node : expression.getNodes())
            for (const auto * child : node.children)
                parents[child].push_back(&node);

        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
        VectorWithMemoryTracking<const ActionsDAG::Node *> kept;
        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();
            if (!visited.insert(node).second)
                continue;

            IFunctionBase::ShortCircuitSettings short_circuit_settings;
            if (hasRowDependentFunctions(*node)
                || (node->type == ActionsDAG::ActionType::FUNCTION
                    && node->function_base->isShortCircuit(short_circuit_settings, node->children.size())))
            {
                functions_to_keep_below.insert(node);
                kept.push_back(node);
            }

            if (auto it = parents.find(node); it != parents.end())
                stack.insert(stack.end(), it->second.begin(), it->second.end());
        }

        /// The lower part calculates on all rows a node that the lifted part uses too. So a function that uses a lazily calculated
        /// argument of the kept ones, such as `intDiv(1, number)` in two branches of `if`, stays below as well.
        const auto lazy_executed_nodes
            = ExpressionActions::findLazyExecutedNodesThatCannotBeExecutedOnMoreRows(expression, settings.actions_settings);
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> below;
        stack = std::move(kept);
        while (!lazy_executed_nodes.empty() && !stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();
            if (!below.insert(node).second)
                continue;

            stack.insert(stack.end(), node->children.begin(), node->children.end());
            if (lazy_executed_nodes.contains(node))
                if (auto it = parents.find(node); it != parents.end())
                    for (const auto * parent : it->second)
                        if (functions_to_keep_below.insert(parent).second)
                            stack.push_back(parent);
        }
    }

    auto [needed_for_sorting, unneeded_for_sorting, _]
        = expression.splitActionsBySortingDescription(sort_columns, std::move(functions_to_keep_below));

    // No calculations can be postponed.
    if (unneeded_for_sorting.trivial())
        return 0;

    /// `arrayJoin` can change the number of rows produced by an expression.
    /// Lifting it above the `SortingStep` is unsound when the sort has a
    /// `LIMIT` pushed down to it: the `LIMIT` would truncate input rows
    /// before `arrayJoin` expansion, silently dropping rows that should
    /// have been produced. See #82279.
    ///
    /// When the sort has no `LIMIT`, the lift is still required for
    /// correctness in queries that `ORDER BY` a column whose value comes
    /// from `arrayJoin` (the planner emits a `SortDescription` that omits
    /// such columns because they are not yet materialized below the sort;
    /// the lift makes the sort run on the un-expanded rows and lets
    /// `arrayJoin` produce its per-group rows in array-element order
    /// above the sort).
    if (sorting_step->getLimit() != 0 && unneeded_for_sorting.hasArrayJoin())
        return 0;

    if (!areNodesConvertableToBlock(needed_for_sorting.getOutputs()) || !areNodesConvertableToBlock(unneeded_for_sorting.getInputs()))
        return 0;

    // Sorting (parent_node) -> Expression (child_node)
    auto & node_with_needed = nodes.emplace_back();
    std::swap(node_with_needed.children, child_node->children);
    child_node->children = {&node_with_needed};

    node_with_needed.step = std::make_unique<ExpressionStep>(getChildOutputHeader(node_with_needed), std::move(needed_for_sorting));
    node_with_needed.step->setStepDescription(*child_step);
    // Sorting (parent_node) -> so far the origin Expression (child_node) -> NeededCalculations (node_with_needed)

    std::swap(parent_step, child_step);
    // so far the origin Expression (parent_node) -> Sorting (child_node) -> NeededCalculations (node_with_needed)

    sorting_step->updateInputHeader(getChildOutputHeader(*child_node));

    auto description = parent_step->getStepDescription();
    auto new_expression_step = std::make_unique<DB::ExpressionStep>(child_step->getOutputHeader(), std::move(unneeded_for_sorting));
    new_expression_step->setStepDescription(fmt::format("{} [lifted up part]", description), settings.max_step_description_length);
    parent_step = std::move(new_expression_step);
    // UneededCalculations (parent_node) -> Sorting (child_node) -> NeededCalculations (node_with_needed)

    return 3;
}
}
