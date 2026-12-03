#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>

#include <ranges>

namespace DB::QueryPlanOptimizations
{

namespace
{

/// The input that a DAG passes to the output `name` as it is, maybe with another name, and that nothing else uses.
const ActionsDAG::Node * findPassedInput(const ActionsDAG & dag, const String & name)
{
    const auto * output = dag.tryFindInOutputs(name);
    if (!output)
        return nullptr;

    /// the nodes from the output down to the input
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> passing_nodes;
    const auto * input = output;
    for (; input->type == ActionsDAG::ActionType::ALIAS; input = input->children.front())
        passing_nodes.insert(input);
    if (input->type != ActionsDAG::ActionType::INPUT)
        return nullptr;
    passing_nodes.insert(input);

    for (const auto & node : dag.getNodes())
        if (!passing_nodes.contains(&node) && std::ranges::any_of(node.children, [&](const auto * child) { return passing_nodes.contains(child); }))
            return nullptr;

    if (std::ranges::count_if(dag.getOutputs(), [&](const auto * node) { return passing_nodes.contains(node); }) != 1)
        return nullptr;

    return input;
}

/// The output `name` now passes the input `new_input`.
void replacePassedInput(ActionsDAG & dag, const String & name, const NameAndTypePair & new_input)
{
    const auto * input = &dag.addInput(new_input.name, new_input.type);
    const auto * replacement = new_input.name == name ? input : &dag.addAlias(*input, name);
    for (auto & output : dag.getOutputs())
        if (output->result_name == name)
            output = replacement;
    dag.removeUnusedActions();
}

ActionsDAG * tryGetExpression(IQueryPlanStep & step)
{
    if (auto * expression_step = typeid_cast<ExpressionStep *>(&step))
        return &expression_step->getExpression();
    if (auto * filter_step = typeid_cast<FilterStep *>(&step))
        return &filter_step->getExpression();
    return nullptr;
}

}

size_t tryReadArraySizesForArrayJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes &, const Optimization::ExtraSettings &)
{
    auto * array_join_step = typeid_cast<ArrayJoinStep *>(parent_node->step.get());
    if (!array_join_step || parent_node->children.size() != 1)
        return 0;

    size_t updated_layers = 0;
    for (const auto & column : array_join_step->getOnlySizesColumns())
    {
        const auto & type = array_join_step->getInputHeaders().front()->getByName(column).type;
        if (!isArray(type) && !isMap(type))
            continue;

        /// the steps that pass the array from the read, from the top, and the name of the array below each one
        VectorWithMemoryTracking<std::pair<QueryPlan::Node *, String>> passing_steps;
        auto * node = parent_node->children.front();
        String name = column;
        while (node->children.size() == 1)
        {
            if (const auto * dag = tryGetExpression(*node->step))
            {
                const auto * input = findPassedInput(*dag, name);
                if (!input)
                    break;
                passing_steps.emplace_back(node, name);
                name = input->result_name;
            }
            else if (const auto * lower_array_join_step = typeid_cast<const ArrayJoinStep *>(node->step.get()))
            {
                /// it only repeats the rows of the column
                if (lower_array_join_step->getReadColumns().contains(name))
                    break;
                passing_steps.emplace_back(node, name);
            }
            else
                break;
            node = node->children.front();
        }

        auto * read_step = typeid_cast<ReadFromMergeTree *>(node->step.get());
        if (!read_step)
            continue;

        auto sizes_name = read_step->tryReadSubcolumnInsteadOfColumn(name, "size0");
        if (!sizes_name)
            continue;

        /// from the read up: each step passes the sizes with the name that it gave to the array
        NameAndTypePair sizes{*sizes_name, std::make_shared<DataTypeUInt64>()};
        for (auto & [passing_node, output_name] : passing_steps | std::views::reverse)
        {
            if (auto * dag = tryGetExpression(*passing_node->step))
                replacePassedInput(*dag, output_name, sizes);
            passing_node->step->updateInputHeader(passing_node->children.front()->step->getOutputHeader(), 0);
            sizes.name = output_name;
        }
        array_join_step->updateInputHeader(parent_node->children.front()->step->getOutputHeader(), 0);

        updated_layers = std::max(updated_layers, passing_steps.size() + 2);
    }

    return updated_layers;
}

}
