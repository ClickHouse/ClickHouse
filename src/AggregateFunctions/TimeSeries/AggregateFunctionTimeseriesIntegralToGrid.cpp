#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesIntegralToGrid.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHelpers.h>


namespace DB
{

void registerAggregateFunctionTimeseriesIntegralToGrid(AggregateFunctionFactory & factory);
void registerAggregateFunctionTimeseriesIntegralToGrid(AggregateFunctionFactory & factory)
{
    /// timeSeriesIntegralToGrid documentation
    FunctionDocumentation::Description description_timeSeriesIntegralToGrid = R"(
Aggregate function that takes time series data as pairs of timestamps and values and calculates [PromQL-like integral](https://prometheus.io/docs/prometheus/latest/querying/functions/#integral) from this data on a regular time grid described by start timestamp, end timestamp and step. For each point on the grid the samples for calculating the integral are considered within the specified time window.

The integral is the area under the time series, in units of the value multiplied by seconds: the sum over the intervals between neighbouring samples of the height of the interval multiplied by its length in seconds. A window with one sample has no interval, so its integral is 0. Like in Prometheus, a NaN value counts as 0, so the samples next to it still give an area.

The strategy follows the samples as the last argument and selects the height of an interval: `0` is the value of the left sample, `1` is the value of the right sample, and `2` is the average of the two values (the trapezoidal rule, which PromQL uses when a query gives no strategy). It is either one number used at every grid point, or an array with one number per grid point, and it must be the same in every row. Like in Prometheus, any other value is not an error and means the trapezoidal rule.

The samples can be passed in one of three forms:
- as two arguments `timestamp` and `value`, where each row holds a single sample;
- as two arrays of timestamps and values, where each row holds a whole time series;
- as a single array of `(timestamp, value)` tuples, where each row holds a whole time series.

If several samples have the same timestamp, only one of them is used: the sample with the greatest value. A NaN value loses to any other value, so a NaN value is used only if all samples at this timestamp are NaN.

<Warning>
This function is in private preview, enable it by setting `enable_time_series_aggregate_functions=true`.
</Warning>
    )";
    FunctionDocumentation::Syntax syntax_timeSeriesIntegralToGrid = R"(
timeSeriesIntegralToGrid(start_timestamp, end_timestamp, grid_step, staleness)(timestamp, value, strategy)
timeSeriesIntegralToGrid(start_timestamp, end_timestamp, grid_step, staleness)(samples, strategy)
    )";
    FunctionDocumentation::Parameters parameters_timeSeriesIntegralToGrid = {
        {"start_timestamp", "Specifies start of the grid. It can also be a fractional number, or a string containing a number or a date-time text.", {"UInt32", "DateTime", "DateTime64", "Float*", "Decimal*", "String"}},
        {"end_timestamp", "Specifies end of the grid. It can also be a fractional number, or a string containing a number or a date-time text.", {"UInt32", "DateTime", "DateTime64", "Float*", "Decimal*", "String"}},
        {"grid_step", "Specifies step of the grid in seconds. It can also be a fractional number, or a string containing a number or a duration like '15s' or '1m'.", {"UInt32", "Float*", "Decimal*", "String"}},
        {"staleness", "Specifies the maximum staleness in seconds of the considered samples. The staleness window is a left-open and right-closed interval. It can also be a fractional number, or a string containing a number or a duration like '15s' or '1m'.", {"UInt32", "Float*", "Decimal*", "String"}}
    };
    FunctionDocumentation::Arguments arguments_timeSeriesIntegralToGrid = {
        {"timestamp", "Timestamp of the sample. Can be individual values or arrays.", {"UInt32", "DateTime", "DateTime64", "Array(UInt32)", "Array(DateTime)", "Array(DateTime64)"}},
        {"value", "Value of the time series corresponding to the timestamp. Can be individual values or arrays.", {"Float*", "Array(Float*)"}},
        {"samples", "Samples of the time series passed as an array of tuples `(timestamp, value)`, where the tuple elements have the timestamp and value types listed above. An alternative to passing the timestamps and the values as two separate arguments.", {"Array(Tuple(T1, T2))"}},
        {"strategy", "Specifies the height of an interval between two samples: `0` for the value of the left sample, `1` for the value of the right sample, `2` for the average of the two values. Any other value means `2`. Either one number for the whole grid or an array with one number per grid point. Must be the same in every row.", {"Float*", "UInt8/16/32/64", "Int8/16/32/64", "Array(Float*)", "Array(UInt8/16/32/64)", "Array(Int8/16/32/64)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_timeSeriesIntegralToGrid = {"Returns the integral of values on the specified grid. The returned array contains one value for each time grid point. The value is NULL if there are no samples within the window for a particular grid point.", {"Array(Nullable(Float64))"}};
    FunctionDocumentation::Examples examples_timeSeriesIntegralToGrid = {
    {
        "Basic usage with individual timestamp-value pairs",
        R"(
SET enable_time_series_aggregate_functions = 1;
WITH
    -- NOTE: the gap between 140 and 190 is to show how values are filled for ts = 150, 165, 180 according to window parameter
    [110, 120, 130, 140, 190, 200, 210, 220, 230]::Array(DateTime) AS timestamps,
    [1, 1, 3, 4, 5, 5, 8, 12, 13]::Array(Float32) AS values, -- array of values corresponding to timestamps above
    90 AS start_ts,       -- start of timestamp grid
    90 + 120 AS end_ts,   -- end of timestamp grid
    15 AS step_seconds,   -- step of timestamp grid
    45 AS window_seconds  -- "staleness" window
SELECT timeSeriesIntegralToGrid(start_ts, end_ts, step_seconds, window_seconds)(timestamp, value, 2) -- 2 is the trapezoidal rule
FROM
(
    -- This subquery converts arrays of timestamps and values into rows of `timestamp`, `value`
    SELECT
        arrayJoin(arrayZip(timestamps, values)) AS ts_and_val,
        ts_and_val.1 AS timestamp,
        ts_and_val.2 AS value
);
        )",
        R"(
┌─timeSeriesIntegralToGrid(start_ts, end_ts, step_seconds, window_seconds)(timestamp, value, 2)─┐
│ [NULL,NULL,10,30,65,35,0,0,115]                                                               │
└───────────────────────────────────────────────────────────────────────────────────────────────┘
        )"
    },
    {
        "Using array arguments",
        R"(
SET enable_time_series_aggregate_functions = 1;
WITH
    [110, 120, 130, 140, 190, 200, 210, 220, 230]::Array(DateTime) AS timestamps,
    [1, 1, 3, 4, 5, 5, 8, 12, 13]::Array(Float32) AS values,
    90 AS start_ts,
    90 + 120 AS end_ts,
    15 AS step_seconds,
    45 AS window_seconds
SELECT timeSeriesIntegralToGrid(start_ts, end_ts, step_seconds, window_seconds)(timestamps, values, 2);
        )",
        R"(
┌─timeSeriesIntegralToGrid(start_ts, end_ts, step_seconds, window_seconds)(timestamps, values, 2)─┐
│ [NULL,NULL,10,30,65,35,0,0,115]                                                                 │
└─────────────────────────────────────────────────────────────────────────────────────────────────┘
        )"
    },
    {
        "Choosing the strategy",
        R"(
SET enable_time_series_aggregate_functions = 1;
WITH
    [110, 120, 130, 140, 190, 200, 210, 220, 230]::Array(DateTime) AS timestamps,
    [1, 1, 3, 4, 5, 5, 8, 12, 13]::Array(Float32) AS values,
    90 AS start_ts,
    90 + 120 AS end_ts,
    15 AS step_seconds,
    45 AS window_seconds
SELECT
    timeSeriesIntegralToGrid(start_ts, end_ts, step_seconds, window_seconds)(timestamps, values, 0) AS left_point,
    timeSeriesIntegralToGrid(start_ts, end_ts, step_seconds, window_seconds)(timestamps, values, 1) AS right_point;
        )",
        R"(
┌─left_point──────────────────────┬─right_point─────────────────────┐
│ [NULL,NULL,10,20,50,30,0,0,100] │ [NULL,NULL,10,40,80,40,0,0,130] │
└─────────────────────────────────┴─────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_timeSeriesIntegralToGrid = {26, 12};
    FunctionDocumentation::Category category_timeSeriesIntegralToGrid = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_timeSeriesIntegralToGrid = {description_timeSeriesIntegralToGrid, syntax_timeSeriesIntegralToGrid, arguments_timeSeriesIntegralToGrid, parameters_timeSeriesIntegralToGrid, returned_value_timeSeriesIntegralToGrid, examples_timeSeriesIntegralToGrid, introduced_in_timeSeriesIntegralToGrid, category_timeSeriesIntegralToGrid};

    factory.registerFunction("timeSeriesIntegralToGrid",
        {[](const String & name, const DataTypes & argument_types, const Array & parameters, const Settings * settings) -> AggregateFunctionPtr
        {
            assertTimeseriesParametersCount(name, parameters, 4, "start_timestamp, end_timestamp, step, window");
            auto make_function = [&]<typename TimestampType, typename ValueType>(DateTime64 start, DateTime64 end, Decimal64 step, Decimal64 window, UInt32 grid_scale, UInt32 column_timestamp_scale) -> AggregateFunctionPtr
            {
                /// The strategy follows the samples: it is a number for the whole grid, or an array with a number for each grid point.
                using Function = AggregateFunctionTimeseriesIntegralToGrid<TimestampType, ValueType>;
                AggregateFunctionTimeseriesConstantArgument::checkType(Function::strategy_name, argument_types.back());

                return std::make_shared<Function>(argument_types, parameters, start, end, step, window, grid_scale, column_timestamp_scale);
            };
            return createAggregateFunctionTimeseries(name, argument_types, parameters, settings, make_function,
                AggregateFunctionTimeseriesIntegralToGrid<DateTime64, Float64>::num_extra_arguments);
        },
        documentation_timeSeriesIntegralToGrid});
}

}
