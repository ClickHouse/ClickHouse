#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesAvg.h>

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

AggregateFunctionPtr createAggregateFunctionTimeSeriesAvg(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings * settings)
{
    checkTimeseriesAggregateFunctionsEnabled(name, settings);

    assertNoParameters(name, parameters);
    assertUnary(name, argument_types);

    const auto & value_type = argument_types[0];

    if (value_type->getTypeId() == TypeIndex::Float64)
        return std::make_shared<AggregateFunctionTimeSeriesAvg<Float64>>(argument_types);

    if (value_type->getTypeId() == TypeIndex::Float32)
        return std::make_shared<AggregateFunctionTimeSeriesAvg<Float32>>(argument_types);

    throw Exception(
        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
        "Illegal type {} of the argument for aggregate function {}, it must be Float32 or Float64",
        value_type->getName(), name);
}

}

void registerAggregateFunctionTimeSeriesAvg(AggregateFunctionFactory & factory);
void registerAggregateFunctionTimeSeriesAvg(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Aggregate function that calculates the average of floating-point values the way the [PromQL `avg` operator](https://prometheus.io/docs/prometheus/latest/querying/operators/#aggregation-operators) does.

Unlike [`avg`](/reference/functions/aggregate-functions/avg), the function returns a finite result when the sum of the values does not fit into `Float64` while their average does.
It adds the values with a compensated summation, which reduces the rounding error.
When the next value would make the sum infinite, it continues with the average of the values instead of their sum.
From that point the result is approximate: it can differ from the exact average in the last digits, and it can depend on the order of the values and on the number of threads.

The result is NaN if there are no values or if one of them is NaN.
An infinite value gives an infinite result of the same sign, and infinite values of both signs give NaN.

To calculate an average for each position of arrays, as PromQL does for each point in time, use the function with the `-ForEach` combinator: `timeSeriesAvgForEach`.
A NULL element is skipped, and a position with no values gives NULL.

<Warning>
This function is in private preview, enable it by setting `enable_time_series_aggregate_functions=true`.
</Warning>
    )";
    FunctionDocumentation::Syntax syntax = R"(
timeSeriesAvg(value)
    )";
    FunctionDocumentation::Arguments arguments = {
        {"value", "Values to calculate the average of.", {"Float32", "Float64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the average of the values, or NaN if there are no values.", {"Float64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Basic usage",
        R"(
SET enable_time_series_aggregate_functions = 1;
SELECT timeSeriesAvg(value)
FROM (SELECT arrayJoin([8., 10., 12.]) AS value);
        )",
        R"(
┌─timeSeriesAvg(value)─┐
│                   10 │
└──────────────────────┘
        )"
    },
    {
        "Values whose sum does not fit into Float64",
        R"(
SET enable_time_series_aggregate_functions = 1;
-- The sum of the two values is greater than the largest `Float64` value, but their average is not.
SELECT timeSeriesAvg(value), avg(value)
FROM (SELECT arrayJoin([1.5e308, 1e308]) AS value);
        )",
        R"(
┌─timeSeriesAvg(value)─┬─avg(value)─┐
│             1.25e308 │        inf │
└──────────────────────┴────────────┘
        )"
    },
    {
        "An average for each position of arrays",
        R"(
SET enable_time_series_aggregate_functions = 1;
-- Each row is one time series with a value for each of three points in time, NULL where it has no value.
SELECT timeSeriesAvgForEach(values)
FROM
(
    SELECT arrayJoin([
        [1.5e308, 8., NULL],
        [1e308, NULL, NULL],
        [NULL, 12., NULL]]) AS values
);
        )",
        R"(
┌─timeSeriesAvgForEach(values)─┐
│ [1.25e308,10,NULL]           │
└──────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction("timeSeriesAvg", {createAggregateFunctionTimeSeriesAvg, documentation});
}

}
