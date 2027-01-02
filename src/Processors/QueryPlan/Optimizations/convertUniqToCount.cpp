#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/AggregatingStep.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionSkipNaN.h>
#include <AggregateFunctions/IAggregateFunction.h>

#include <DataTypes/DataTypeNullable.h>

#include <Common/typeid_cast.h>

#include <algorithm>

namespace DB::QueryPlanOptimizations
{

namespace
{

bool isUniqFunction(const IAggregateFunction & function)
{
    const String name = function.getName();
    const bool is_uniq = name == "uniq" || name == "uniqHLL12" || name == "uniqExact" || name == "uniqTheta" || name == "uniqCombined" || name == "uniqCombined64";

    return is_uniq && function.getParameters().empty() && !canContainNull(*function.getResultType());
}

bool canReplaceUniqWithCount(const IAggregateFunction & function)
{
    int64_t count_of_nullable_args = std::ranges::count_if(function.getArgumentTypes(), [](const DataTypePtr & type) { return canContainNull(*type); });
    return count_of_nullable_args <= 1;
}

std::pair<AggregateFunctionPtr, Names> makeCountFunctionReplacement(const AggregateDescription & uniq_aggregate)
{
    const auto & uniq_argument_types = uniq_aggregate.function->getArgumentTypes();
    DataTypes argument_types;
    Names argument_names;

    for (size_t i = 0; i < uniq_argument_types.size(); ++i)
    {
        if (canContainNull(*uniq_argument_types[i]))
        {
            argument_types.push_back(uniq_argument_types[i]);
            argument_names.push_back(uniq_aggregate.argument_names[i]);
        }
    }

    AggregateFunctionProperties properties;
    auto count_function = AggregateFunctionFactory::instance().get("count", NullsAction::EMPTY, argument_types, {}, properties);

    return {std::move(count_function), std::move(argument_names)};
}

}

size_t tryConvertUniqToCount(QueryPlan::Node * parent_node, QueryPlan::Nodes & /*nodes*/, const Optimization::ExtraSettings & /*settings*/)
{
    auto * aggregating_step = typeid_cast<AggregatingStep *>(parent_node->step.get());
    if (!aggregating_step || !aggregating_step->isFinal())
        return 0;

    bool converted = false;
    const AggregateDescriptions aggregates = aggregating_step->getAggregateDescriptions();

    for (size_t i = 0; i < aggregates.size(); ++i)
    {
        if (!isUniqFunction(*aggregates[i].function))
            continue;

        if (!canReplaceUniqWithCount(*aggregates[i].function))
            continue;

        /// With `aggregate_functions_skip_nan`, `uniq` does not count NaN values,
        /// while `SELECT DISTINCT` and `GROUP BY` emit rows for them.
        if (isAggregateFunctionSkippingNaN(*aggregates[i].function))
            continue;

        if (!areRowsDistinctBy(*parent_node->children.front(), aggregates[i].argument_names))
            continue;

        auto [count_function, count_arguments] = makeCountFunctionReplacement(aggregates[i]);
        aggregating_step->replaceAggregateFunction(i, std::move(count_function), count_arguments);
        converted = true;
    }

    return converted;
}

}
