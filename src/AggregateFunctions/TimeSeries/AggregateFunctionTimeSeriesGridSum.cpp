#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesGridSum.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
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
    template <typename Traits>
    AggregateFunctionPtr createAggregateFunctionTimeSeriesGridSum(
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

        return std::make_shared<AggregateFunctionTimeSeriesGridSum<Traits>>(argument_types);
    }

    /// The documentation shared by the two functions: `what` names the result, `operator_name` the PromQL operator, and `example_result`
    /// is the result of the example: three series, a float at the first grid point of one and histograms of the others, a histogram
    /// with 2 and 6 observations summing to 4 and 8, and one with 1 observation summing to 2 at the second grid point.
    FunctionDocumentation makeDocumentation(
        std::string_view name, std::string_view what, std::string_view operator_name, std::string_view example_result)
    {
        FunctionDocumentation::Description description = fmt::format(R"(
Aggregates the grids of several time series into one grid: {}. Each row is the grid of one time series, in two arrays with one element per
grid point: `values` with the floats and `histograms` with the native histograms, as the aggregate function
`timeSeriesLastToGrid(samples, histograms)` returns them. An empty array means that the series has no sample of its kind at any grid
point; the non-empty arrays must have the same size.

At each grid point the floats are aggregated with each other and the histograms with each other, as PromQL's aggregation operator `{}`
does: the histograms, which must be float ones, summed with Kahan-Babuska-Neumaier compensation, the result without empty buckets. A grid
point gets no result where the series have both floats and histograms there, or histograms with custom buckets and with exponential
buckets. The result is a tuple of the `values` and the `histograms` of the aggregated grid, each array empty if it has no result at any
grid point.

<Note>
This function is in private preview, enable it by setting `enable_time_series_aggregate_functions = 1`.
</Note>
    )", what, operator_name);
        FunctionDocumentation::Syntax syntax = fmt::format("{}(values, histograms)", name);
        FunctionDocumentation::Arguments arguments = {
            {"values", "The floats of the grid of a time series, NULL at a grid point without one.", {"Array(Nullable(Float64))"}},
            {"histograms", "The native histograms of the grid of a time series, NULL at a grid point without one: the element `histograms` of the result of `timeSeriesLastToGrid(samples, histograms)`.", {"Array(Nullable(Tuple(...)))"}},
        };
        FunctionDocumentation::Parameters parameters = {};
        FunctionDocumentation::ReturnedValue returned_value = {
            "Returns the aggregated grid.", {"Tuple(values Array(Nullable(Float64)), histograms Array(Nullable(Tuple(...))))"}};
        FunctionDocumentation::Examples examples = {
        {
            "Aggregating a series of floats and two series of native histograms",
            fmt::format(R"(
SET enable_time_series_aggregate_functions = 1;
SELECT (tupleElement(grid, 'values'), arrayMap(h -> (tupleElement(h, 'count_float'), tupleElement(h, 'sum'), tupleElement(h, 'positive_float')), tupleElement(grid, 'histograms'))) AS result
FROM
(
    SELECT {}(values, CAST(histograms, 'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))')) AS grid
    FROM values('values Array(Nullable(Float64)), histograms Array(Nullable(Tuple(Bool, String, Int8, Float64, Float64, Int64, Int64, Float64, Float64, Array(Tuple(Int32, Int64)), Array(Tuple(Int32, Int64)), Array(Tuple(Int32, Float64)), Array(Tuple(Int32, Float64)), Array(Float64))))',
        ([1., NULL], []),
        ([], [(true, 'unknown', 0, 0., 4., 0, 0, 2., 0., [], [], [(0, 2.)], [], []), (true, 'unknown', 0, 0., 8., 0, 0, 6., 0., [], [], [(0, 6.)], [], [])]),
        ([], [NULL, (true, 'unknown', 0, 0., 2., 0, 0, 1., 0., [], [], [(0, 1.)], [], [])]))
);
            )", name),
            String{example_result}
        }
        };
        FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
        FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
        return {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};
    }
}


void registerAggregateFunctionTimeSeriesGridSum(AggregateFunctionFactory & factory);
void registerAggregateFunctionTimeSeriesGridSum(AggregateFunctionFactory & factory)
{
    /// The float and the histogram at the first grid point can't be aggregated together, so it has no result.
    factory.registerFunction(AggregateFunctionTimeSeriesGridSumTraits::name,
        {createAggregateFunctionTimeSeriesGridSum<AggregateFunctionTimeSeriesGridSumTraits>,
         makeDocumentation(AggregateFunctionTimeSeriesGridSumTraits::name, "their sum", "sum", "([],[(NULL,NULL,[]),(7,10,[(0,7)])])")});

    factory.registerFunction(AggregateFunctionTimeSeriesGridAvgTraits::name,
        {createAggregateFunctionTimeSeriesGridSum<AggregateFunctionTimeSeriesGridAvgTraits>,
         makeDocumentation(AggregateFunctionTimeSeriesGridAvgTraits::name, "their mean", "avg", "([],[(NULL,NULL,[]),(3.5,5,[(0,3.5)])])")});
}

}
