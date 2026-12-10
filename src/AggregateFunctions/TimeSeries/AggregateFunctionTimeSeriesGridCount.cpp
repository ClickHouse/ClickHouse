#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesGridCount.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHelpers.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{
    AggregateFunctionPtr createAggregateFunctionTimeSeriesGridCount(
        const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings * settings)
    {
        checkTimeseriesAggregateFunctionsEnabled(name, settings);
        assertNoParameters(name, parameters);

        if (argument_types.size() != 2)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Aggregate function {} requires 2 arguments: {}(values, histograms)", name, name);

        const DataTypePtr values_type = make_intrusive<DataTypeArray>(makeNullable(make_intrusive<DataTypeFloat64>()));
        if (!argument_types[0]->equals(*values_type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument #1 (values) of aggregate function {} has wrong type {}, it must be {}",
                name, argument_types[0]->getName(), values_type->getName());

        const DataTypePtr & histograms_type = TimeSeriesHistogramsColumns::getHistogramGridType();
        if (!argument_types[1]->equals(*histograms_type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument #2 (histograms) of aggregate function {} has wrong type {}, it must be the histogram grid "
                "returned by timeSeriesLastToGrid(samples, histograms): {}",
                name, argument_types[1]->getName(), histograms_type->getName());

        return std::make_shared<AggregateFunctionTimeSeriesGridCount>(argument_types);
    }
}


void registerAggregateFunctionTimeSeriesGridCount(AggregateFunctionFactory & factory);
void registerAggregateFunctionTimeSeriesGridCount(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Counts the time series with a sample at each grid point. Each row is the grid of one time series, in two arrays with one element per
grid point: `values` with the floats and `histograms` with the native histograms, as the aggregate function
`timeSeriesLastToGrid(samples, histograms)` returns them. An empty array means that the series has no sample of its kind at any grid
point; the non-empty arrays must have the same size.

A sample of either kind is counted, as PromQL's aggregation operator `count` does. The result has one element per grid point, NULL
where no series has a sample.

<Note>
This function is in private preview, enable it by setting `enable_time_series_aggregate_functions = 1`.
</Note>
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesGridCount(values, histograms)";
    FunctionDocumentation::Arguments arguments = {
        {"values", "The floats of the grid of a time series, NULL at a grid point without one.", {"Array(Nullable(Float64))"}},
        {"histograms", "The native histograms of the grid of a time series, NULL at a grid point without one: the element `histograms` of the result of `timeSeriesLastToGrid(samples, histograms)`.", {"Array(Nullable(Tuple(...)))"}},
    };
    FunctionDocumentation::Parameters parameters = {};
    FunctionDocumentation::ReturnedValue returned_value = {
        "Returns the number of the series with a sample at each grid point.", {"Array(Nullable(Float64))"}};
    FunctionDocumentation::Examples examples = {
    {
        "Counting a series of floats and two series of native histograms",
        R"(
SET enable_time_series_aggregate_functions = 1;
SELECT timeSeriesGridCount(values, CAST(histograms, 'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))')) AS result
FROM values('values Array(Nullable(Float64)), histograms Array(Nullable(Tuple(Bool, String, Int8, Float64, Float64, Int64, Int64, Float64, Float64, Array(Tuple(Int32, Int64)), Array(Tuple(Int32, Int64)), Array(Tuple(Int32, Float64)), Array(Tuple(Int32, Float64)), Array(Float64))))',
    ([1., NULL, NULL], []),
    ([], [(false, 'unknown', 0, 0., 4., 2, 0, 0., 0., [(0, 2)], [], [], [], []), (false, 'unknown', 0, 0., 8., 6, 0, 0., 0., [(0, 6)], [], [], [], []), NULL]),
    ([], [NULL, (true, 'unknown', 0, 0., 2., 0, 0, 1., 0., [], [], [(0, 1.)], [], []), NULL]));
        )",
        "[2,2,NULL]"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction(AggregateFunctionTimeSeriesGridCount::name, {createAggregateFunctionTimeSeriesGridCount, documentation});
}

}
