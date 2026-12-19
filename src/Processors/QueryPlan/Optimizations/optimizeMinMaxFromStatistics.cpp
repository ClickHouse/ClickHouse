#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Functions/IFunction.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>

namespace DB::QueryPlanOptimizations
{

namespace
{

const ActionsDAG::Node * findOutput(const ActionsDAG & dag, const String & name)
{
    const auto & outputs = dag.getOutputs();
    const auto it = std::find_if(outputs.begin(), outputs.end(), [&](const auto * output) { return output->result_name == name; });
    return it == outputs.end() ? nullptr : *it;
}

bool collectDeterministicInputs(const ActionsDAG::Node * node, NameSet & inputs)
{
    VectorWithMemoryTracking<const ActionsDAG::Node *> stack{node};
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    while (!stack.empty())
    {
        const auto * current = stack.back();
        stack.pop_back();
        if (!visited.insert(current).second)
            continue;

        if (current->type == ActionsDAG::ActionType::ARRAY_JOIN)
            return false;
        if (current->type == ActionsDAG::ActionType::FUNCTION && !current->function_base->isDeterministic())
            return false;
        if (current->type == ActionsDAG::ActionType::INPUT)
            inputs.insert(current->result_name);

        for (const auto * child : current->children)
            stack.push_back(child);
    }
    return true;
}

bool mapToInputs(const ActionsDAG & dag, NameSet & arguments, NameSet & columns_constant_in_file)
{
    NameSet argument_inputs;
    for (const auto & argument : arguments)
    {
        const auto * input = findOutput(dag, argument);
        if (!input)
            return false;
        while (input->type == ActionsDAG::ActionType::ALIAS)
            input = input->children.front();
        if (input->type != ActionsDAG::ActionType::INPUT)
            return false;
        argument_inputs.insert(input->result_name);
    }

    NameSet constant_inputs;
    for (const auto & column : columns_constant_in_file)
    {
        const auto * output = findOutput(dag, column);
        if (!output || !collectDeterministicInputs(output, constant_inputs))
            return false;
    }

    arguments = std::move(argument_inputs);
    columns_constant_in_file = std::move(constant_inputs);
    return true;
}

}

size_t tryMinMaxFromFormatStatistics(QueryPlan::Node * parent_node, QueryPlan::Nodes & /*nodes*/, const Optimization::ExtraSettings & /*settings*/)
{
    const auto * aggregating = typeid_cast<const AggregatingStep *>(parent_node->step.get());
    if (!aggregating || parent_node->children.size() != 1 || aggregating->isGroupingSets())
        return 0;

    const auto & params = aggregating->getParams();
    if (params.aggregates.empty())
        return 0;

    NameSet arguments;
    for (const auto & aggregate : params.aggregates)
    {
        const String function_name = aggregate.function->getName();
        if ((function_name != "min" && function_name != "max") || aggregate.argument_names.size() != 1 || !aggregate.parameters.empty())
            return 0;
        arguments.insert(aggregate.argument_names.front());
    }

    NameSet columns_constant_in_file(params.keys.begin(), params.keys.end());

    QueryPlan::Node * node = parent_node->children.front();
    while (true)
    {
        if (const auto * expression = typeid_cast<const ExpressionStep *>(node->step.get()))
        {
            /// An ARRAY JOIN may remove rows (an empty array), and that can change the minimum or the maximum.
            if (!expression->getTransformTraits().preserves_number_of_rows)
                return 0;
            if (!mapToInputs(expression->getExpression(), arguments, columns_constant_in_file))
                return 0;
        }
        else if (const auto * filter = typeid_cast<const FilterStep *>(node->step.get()))
        {
            const auto & dag = filter->getExpression();
            const auto * filter_node = dag.tryFindInOutputs(filter->getFilterColumnName());
            if (!filter_node)
                return 0;

            NameSet filter_inputs;
            if (!collectDeterministicInputs(filter_node, filter_inputs))
                return 0;
            if (!mapToInputs(dag, arguments, columns_constant_in_file))
                return 0;
            columns_constant_in_file.insert(filter_inputs.begin(), filter_inputs.end());
        }
        else
            break;

        if (node->children.size() != 1)
            return 0;
        node = node->children.front();
    }

    auto * source = dynamic_cast<SourceStepWithFilterBase *>(node->step.get());
    if (!source)
        return 0;

    /// The source replaces all of its rows, so all of its columns must be arguments of `min` / `max` or constant in a file.
    for (const auto & column : *node->step->getOutputHeader())
        if (!arguments.contains(column.name) && !columns_constant_in_file.contains(column.name))
            return 0;

    if (source->supportsMinMaxFromStatistics(columns_constant_in_file))
        source->setMinMaxFromStatistics(columns_constant_in_file);

    return 0;
}

}
