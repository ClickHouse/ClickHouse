#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>

namespace DB::QueryPlanOptimizations
{

size_t tryAggregateFromFormatStatistics(QueryPlan::Node * parent_node, QueryPlan::Nodes & /*nodes*/, const Optimization::ExtraSettings & /*settings*/)
{
    const auto * aggregating = typeid_cast<const AggregatingStep *>(parent_node->step.get());
    if (!aggregating || parent_node->children.size() != 1 || aggregating->isGroupingSets())
        return 0;

    const auto & params = aggregating->getParams();
    if (!params.keys.empty() || params.aggregates.empty())
        return 0;

    bool needs_min = false;
    bool needs_max = false;
    bool total_bytes = false;
    NameSet arguments;
    for (const auto & aggregate : params.aggregates)
    {
        if (aggregate.argument_names.size() != 1 || !aggregate.parameters.empty())
            return 0;
        const String function_name = aggregate.function->getName();
        if (function_name == "min")
            needs_min = true;
        else if (function_name == "max")
            needs_max = true;
        else if (function_name == "sum" || function_name == "avg")
            total_bytes = true;
        else
            return 0;
        arguments.insert(aggregate.argument_names.front());
    }
    if (total_bytes && (needs_min || needs_max))
        return 0;

    QueryPlan::Node * node = parent_node->children.front();
    while (const auto * expression = typeid_cast<const ExpressionStep *>(node->step.get()))
    {
        /// An ARRAY JOIN may remove rows (an empty array), and that can change the minimum or the maximum.
        if (!expression->getTransformTraits().preserves_number_of_rows)
            return 0;

        const auto & outputs = expression->getExpression().getOutputs();
        NameSet inputs;
        for (const auto & argument : arguments)
        {
            const auto it = std::find_if(outputs.begin(), outputs.end(), [&](const auto * output) { return output->result_name == argument; });
            if (it == outputs.end())
                return 0;
            const ActionsDAG::Node * input = *it;
            while (input->type == ActionsDAG::ActionType::ALIAS)
                input = input->children.front();
            if (input->type != ActionsDAG::ActionType::INPUT)
                return 0;
            inputs.insert(input->result_name);
        }
        arguments = std::move(inputs);

        if (node->children.size() != 1)
            return 0;
        node = node->children.front();
    }

    auto * source = dynamic_cast<SourceStepWithFilterBase *>(node->step.get());
    if (!source)
        return 0;

    /// The source can substitute statistics only when every consumer needs the same information.
    /// In particular, a total byte count cannot answer a filter or a per-row expression on `s.size`.
    for (const auto & column : *node->step->getOutputHeader())
        if (!arguments.contains(column.name) || (total_bytes && !column.name.ends_with(".size")))
            return 0;

    if (auto * read = dynamic_cast<ReadFromMergeTree *>(source))
    {
        using Mode = MergeTreeReaderSettings::StringAggregation;
        if (total_bytes)
            read->setStringAggregation(Mode::TotalBytes);
        else if (needs_min && needs_max)
            read->setStringAggregation(Mode::MinMax);
        else
            read->setStringAggregation(needs_min ? Mode::Min : Mode::Max);
    }
    else if (!total_bytes && source->supportsMinMaxFromStatistics())
        source->setMinMaxFromStatistics();

    return 0;
}

}
