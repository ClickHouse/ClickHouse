#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesQuantile.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

AggregateFunctionPtr createAggregateFunctionTimeSeriesQuantile(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings * settings)
{
    checkTimeseriesAggregateFunctionsEnabled(name, settings);

    assertNoParameters(name, parameters);
    assertBinary(name, argument_types);

    const auto & value_type = argument_types[0];
    const auto & level_type = argument_types[1];
    if (!isNativeNumber(level_type))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of the argument `level` for aggregate function {}, it must be a number",
            level_type->getName(), name);

    switch (value_type->getTypeId())
    {
        case TypeIndex::Float64:
            return std::make_shared<AggregateFunctionTimeSeriesQuantile<Float64>>(argument_types);

        case TypeIndex::Float32:
            return std::make_shared<AggregateFunctionTimeSeriesQuantile<Float32>>(argument_types);

        default:
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of the argument `value` for aggregate function {}, it must be Float32 or Float64",
                value_type->getName(),
                name);
    }
}

}

void registerAggregateFunctionTimeSeriesQuantile(AggregateFunctionFactory & factory);
void registerAggregateFunctionTimeSeriesQuantile(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Aggregate function that calculates the quantile of floating-point values the way the [PromQL `quantile` operator](https://prometheus.io/docs/prometheus/latest/querying/operators/#aggregation-operators) does.

The values are sorted, and the level points at the position `level * (count - 1)` among them, counted from zero.
If this position is between two values, the result is a weighted mix of the two, as in [`quantileExactInclusive`](/reference/functions/aggregate-functions/quantileExactInclusive).

Unlike `quantileExactInclusive`, the function does not skip NaN values: a NaN value counts as the smallest value.
The result is NaN when the level points at a NaN value or between a NaN value and the next value.

The level is expected to be between 0 and 1.
The result is `-inf` for a level below 0, `inf` for a level above 1 and NaN for a NaN level.
The result is also NaN if there are no values.

The level is an argument and not a parameter, so it can come from a column.
It must be the same in all rows of a group, otherwise the function throws an exception.

To calculate a quantile for each position of arrays, as PromQL does for each point in time, use the function with the `-ForEach` combinator: `timeSeriesQuantileForEach`.
Each position has its own level.
A NULL element is skipped, and a position with no values gives NULL.

<Warning>
This function is in private preview, enable it by setting `enable_time_series_aggregate_functions=true`.
</Warning>
    )";
    FunctionDocumentation::Syntax syntax = R"(
timeSeriesQuantile(value, level)
    )";
    FunctionDocumentation::Arguments arguments = {
        {"value", "Values to calculate the quantile of.", {"Float32", "Float64"}},
        {"level", "Level of the quantile, from 0 to 1. It must be the same in all rows of a group.", {"Float32/64", "UInt8/16/32/64", "Int8/16/32/64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the quantile of the values at the level, or NaN if there are no values.", {"Float64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Basic usage",
        R"(
SET enable_time_series_aggregate_functions = 1;
SELECT timeSeriesQuantile(value, 0.5)
FROM (SELECT arrayJoin([0., 1., 4.]) AS value);
        )",
        R"(
┌─timeSeriesQuantile(value, 0.5)─┐
│                              1 │
└────────────────────────────────┘
        )"
    },
    {
        "A NaN value counts as the smallest value",
        R"(
SET enable_time_series_aggregate_functions = 1;
-- The sorted values are NaN, 0, 1. The level 0.5 points at 0, and the level 0.2 points between NaN and 0.
SELECT timeSeriesQuantile(value, 0.5), timeSeriesQuantile(value, 0.2), quantileExactInclusive(0.5)(value)
FROM (SELECT arrayJoin([0., 1., nan]) AS value);
        )",
        R"(
┌─timeSeriesQuantile(value, 0.5)─┬─timeSeriesQuantile(value, 0.2)─┬─quantileExactInclusive(0.5)(value)─┐
│                              0 │                            nan │                                0.5 │
└────────────────────────────────┴────────────────────────────────┴────────────────────────────────────┘
        )"
    },
    {
        "A quantile for each position of arrays",
        R"(
SET enable_time_series_aggregate_functions = 1;
-- Each row is one time series with a value for each of three points in time, NULL where it has no value.
-- The levels are the same in every row, one level for each point in time.
SELECT timeSeriesQuantileForEach(values, [0.5, 0.75, 0.5])
FROM
(
    SELECT arrayJoin([
        [0., 8., NULL],
        [1., NULL, NULL],
        [4., 12., NULL]]) AS values
);
        )",
        R"(
┌─timeSeriesQuantileForEach(values, [0.5, 0.75, 0.5])─┐
│ [1,11,NULL]                                         │
└─────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction("timeSeriesQuantile", {createAggregateFunctionTimeSeriesQuantile, documentation});
}

}
