#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesTopKMasks.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int UNKNOWN_AGGREGATE_FUNCTION;
}

namespace Setting
{
    extern const SettingsBool enable_time_series_aggregate_functions;
    extern const SettingsBool enable_time_series_table;
}


namespace
{
    /// `limitk` ranks by the sampling key, so its `rank` already is it, and a 3-argument call has none:
    /// only the 4-argument `topk`/`bottomk` keep a sampling key in their entries.
    template <TimeSeriesTopKMasksKind kind, typename ValueType, bool is_generic_key>
    AggregateFunctionPtr createWithStateLayout(const DataTypes & argument_types)
    {
        if constexpr (kind != TimeSeriesTopKMasksKind::LimitK)
        {
            if (argument_types.size() == 4)
                return std::make_shared<AggregateFunctionTimeSeriesTopKMasks<kind, ValueType, is_generic_key, true>>(argument_types);
        }
        return std::make_shared<AggregateFunctionTimeSeriesTopKMasks<kind, ValueType, is_generic_key, false>>(argument_types);
    }

    template <TimeSeriesTopKMasksKind kind>
    AggregateFunctionPtr createAggregateFunctionTimeSeriesTopKMasks(
        const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings * settings)
    {
        if (settings && (*settings)[Setting::enable_time_series_aggregate_functions] == 0
            && (*settings)[Setting::enable_time_series_table] == 0)
            throw Exception(
                ErrorCodes::UNKNOWN_AGGREGATE_FUNCTION,
                "Aggregate function {} is in private preview and disabled by default. "
                "Enable it with setting enable_time_series_aggregate_functions",
                name);

        assertNoParameters(name, parameters);

        /// `limitk` ranks by the sampling key and requires it; `topk` and `bottomk` rank by value and take
        /// it only to break a tie, so it is optional there and a call without it ranks ties by read order.
        constexpr bool sampling_key_is_required = (kind == TimeSeriesTopKMasksKind::LimitK);
        const bool arity_ok = sampling_key_is_required ? (argument_types.size() == 4)
                                                       : (argument_types.size() == 3 || argument_types.size() == 4);
        if (!arity_ok)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Aggregate function {} requires {}: {}(k, key, {}values)",
                            name,
                            sampling_key_is_required ? "4 arguments" : "3 or 4 arguments",
                            name,
                            sampling_key_is_required ? "sampling_key, " : "[sampling_key, ]");

        const auto * k_array_type = typeid_cast<const DataTypeArray *>(argument_types[0].get());
        const DataTypePtr k_type = k_array_type ? k_array_type->getNestedType() : argument_types[0];
        if (!isNativeUInt(k_type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of 1st argument (k) for aggregate function {}, "
                            "expected an unsigned integer or an array of unsigned integers",
                            argument_types[0]->getName(), name);

        /// UInt64 keys (the group numbers of PromQL queries) are handled by a fast path, keys of any other comparable type (e.g. an array of tags) are kept in a column of the state.
        const bool is_generic_key = !isUInt64(argument_types[1]);
        if (is_generic_key && !argument_types[1]->isComparable())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of 2nd argument (key) for aggregate function {}, expected a comparable type",
                            argument_types[1]->getName(), name);

        if (argument_types.size() == 4 && !isUInt64(argument_types[2]))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of 3rd argument (sampling_key) for aggregate function {}, expected UInt64",
                            argument_types[2]->getName(), name);

        const size_t values_argument_index = argument_types.size() - 1;
        const auto * values_type = typeid_cast<const DataTypeArray *>(argument_types[values_argument_index].get());
        const DataTypePtr value_type = values_type ? removeNullable(values_type->getNestedType()) : nullptr;
        if (!value_type || !isNativeFloat(value_type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of {} argument (values) for aggregate function {}, "
                            "expected an array of Float32, Float64, Nullable(Float32) or Nullable(Float64)",
                            argument_types[values_argument_index]->getName(),
                            (values_argument_index == 3) ? "4th" : "3rd", name);

        const bool is_float64 = value_type->getTypeId() == TypeIndex::Float64;
        if (is_generic_key)
        {
            if (is_float64)
                return createWithStateLayout<kind, Float64, true>(argument_types);
            return createWithStateLayout<kind, Float32, true>(argument_types);
        }
        if (is_float64)
            return createWithStateLayout<kind, Float64, false>(argument_types);
        return createWithStateLayout<kind, Float32, false>(argument_types);
    }

    FunctionDocumentation::ReturnedValue getReturnedValueDocumentation()
    {
        return {"Returns the selected series in the order of ascending `key`, each together with its per-step mask: "
                "`steps_mask[t] = 1` if the series is selected at time step `t`. "
                "Series which are selected at no time step are not returned. `T` is the type of the `key` argument without `Nullable` and `LowCardinality`, as for other aggregate functions (rows with a NULL `key` are skipped).",
                {"Array(Tuple(key T, steps_mask Array(UInt8)))"}};
    }
}

void registerAggregateFunctionTimeSeriesTopKMasks(AggregateFunctionFactory & factory);
void registerAggregateFunctionTimeSeriesTopKMasks(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description_topk = R"(
Selects the time series with the k greatest values at each time step of a time grid.

Each input row is one time series: `key` identifies the series, the optional `sampling_key` is any stable per-series
`UInt64` used to break a tie between equal values, and `values` contains the values of the series aligned to a common
time grid, so the `values` arrays of all rows must have the same size. At each time step, the series with the k greatest
non-NULL values at that step are selected (NaN is considered smaller than any other value). A value tie is broken by
preferring the series with the smaller `sampling_key`, and only then the one with the smaller `key` (keys of types other
than UInt64 are compared as in `ORDER BY`). Without a `sampling_key` a tie is broken by the smaller `key`.

This function implements the `topk()` aggregation operator of PromQL and keeps only one bounded heap of size `k` per
time step, so its state size does not depend on the number of aggregated series.

<Note>
This function is in private preview, enable it by setting `enable_time_series_aggregate_functions = 1`.
</Note>
    )";
    FunctionDocumentation::Syntax syntax_topk = R"(
timeSeriesTopKMasks(k, key[, sampling_key], values)
    )";
    FunctionDocumentation::Arguments arguments_topk = {
        {"k", "How many series to select at each time step, either one value for all time steps or an array with one value per time step. Must be the same for all rows.", {"UInt*", "Array(UInt*)"}},
        {"key", "Identifier of the time series: a UInt64 or a value of any other comparable type, e.g. an array of tags. Keys of other types are compared as in `ORDER BY`.", {"UInt64", "Any"}},
        {"sampling_key", "Optional. Any stable per-series `UInt64` breaking a tie between equal values, e.g. `timeSeriesGroupToSamplingKey(group)` when `key` is a group returned by `timeSeriesTagsToGroup`. Without it a tie is broken by `key` instead.", {"UInt64"}},
        {"values", "Values of the time series aligned to the time grid, one element per time step.", {"Array(Nullable(Float32))", "Array(Nullable(Float64))", "Array(Float32)", "Array(Float64)"}},
    };
    FunctionDocumentation::Parameters parameters = {};
    FunctionDocumentation::ReturnedValue returned_value = getReturnedValueDocumentation();
    FunctionDocumentation::Examples examples_topk = {
    {
        "Selecting the 2 greatest series per time step",
        R"(
SET enable_time_series_aggregate_functions = 1;
WITH [(1, [10., 1., NULL]), (2, [20., 2., 2.]), (3, [30., NULL, 1.])]::Array(Tuple(UInt64, Array(Nullable(Float64)))) AS series
SELECT timeSeriesTopKMasks(2, s.1, s.2)
FROM (SELECT arrayJoin(series) AS s);
        )",
        R"(
[(1,[0,1,0]),(2,[1,1,1]),(3,[1,0,1])]
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 8};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_topk = {description_topk, syntax_topk, arguments_topk, parameters, returned_value, examples_topk, introduced_in, category};

    factory.registerFunction("timeSeriesTopKMasks",
        {createAggregateFunctionTimeSeriesTopKMasks<TimeSeriesTopKMasksKind::TopK>, documentation_topk});

    FunctionDocumentation::Description description_bottomk = R"(
Selects the time series with the k smallest values at each time step of a time grid.

Each input row is one time series: `key` identifies the series, the optional `sampling_key` is any stable per-series
`UInt64` used to break a tie between equal values, and `values` contains the values of the series aligned to a common
time grid, so the `values` arrays of all rows must have the same size. At each time step, the series with the k smallest
non-NULL values at that step are selected (NaN is considered greater than any other value). A value tie is broken by
preferring the series with the smaller `sampling_key`, and only then the one with the smaller `key` (keys of types other
than UInt64 are compared as in `ORDER BY`). Without a `sampling_key` a tie is broken by the smaller `key`.

This function implements the `bottomk()` aggregation operator of PromQL and keeps only one bounded heap of size `k` per
time step, so its state size does not depend on the number of aggregated series.

<Note>
This function is in private preview, enable it by setting `enable_time_series_aggregate_functions = 1`.
</Note>
    )";
    FunctionDocumentation::Syntax syntax_bottomk = R"(
timeSeriesBottomKMasks(k, key[, sampling_key], values)
    )";
    FunctionDocumentation::Examples examples_bottomk = {
    {
        "Selecting the 2 smallest series per time step",
        R"(
SET enable_time_series_aggregate_functions = 1;
WITH [(1, [10., 1., NULL]), (2, [20., 2., 2.]), (3, [30., NULL, 1.])]::Array(Tuple(UInt64, Array(Nullable(Float64)))) AS series
SELECT timeSeriesBottomKMasks(2, s.1, s.2)
FROM (SELECT arrayJoin(series) AS s);
        )",
        R"(
[(1,[1,1,0]),(2,[1,1,1]),(3,[0,0,1])]
        )"
    }
    };
    FunctionDocumentation documentation_bottomk = {description_bottomk, syntax_bottomk, arguments_topk, parameters, returned_value, examples_bottomk, introduced_in, category};

    factory.registerFunction("timeSeriesBottomKMasks",
        {createAggregateFunctionTimeSeriesTopKMasks<TimeSeriesTopKMasksKind::BottomK>, documentation_bottomk});

    FunctionDocumentation::Description description_limitk = R"(
Selects up to k time series at each time step of a time grid, in a deterministic pseudo-random fashion.

Each input row is one time series: `key` identifies the series, `sampling_key` is a per-series hash used as the
selection order, and `values` contains the values of the series aligned to a common time grid (so the `values` arrays
of all rows must have the same size). At each time step, the series with the k smallest sampling keys among the series
with non-NULL values at that step are selected. Sampling key ties are broken by preferring the series with the smaller `key` (keys of types other than UInt64 are compared as in `ORDER BY`).

This function implements the `limitk()` aggregation operator of PromQL and keeps only one bounded heap of size `k` per
time step, so its state size does not depend on the number of aggregated series.

<Note>
This function is in private preview, enable it by setting `enable_time_series_aggregate_functions = 1`.
</Note>
    )";
    FunctionDocumentation::Syntax syntax_limitk = R"(
timeSeriesLimitKMasks(k, key, sampling_key, values)
    )";
    FunctionDocumentation::Arguments arguments_limitk = {
        {"k", "How many series to select at each time step, either one value for all time steps or an array with one value per time step. Must be the same for all rows.", {"UInt*", "Array(UInt*)"}},
        {"key", "Identifier of the time series: a UInt64 or a value of any other comparable type, e.g. an array of tags. Keys of other types are compared as in `ORDER BY`.", {"UInt64", "Any"}},
        {"sampling_key", "Required. A stable per-series `UInt64`, typically a hash, defining the selection order, e.g. `timeSeriesGroupToSamplingKey(group)` when `key` is a group returned by `timeSeriesTagsToGroup`.", {"UInt64"}},
        {"values", "Values of the time series aligned to the time grid, one element per time step.", {"Array(Nullable(Float32))", "Array(Nullable(Float64))", "Array(Float32)", "Array(Float64)"}},
    };
    FunctionDocumentation::Examples examples_limitk = {
    {
        "Selecting 2 series per time step by the smallest sampling keys",
        R"(
SET enable_time_series_aggregate_functions = 1;
WITH [(1, [10., 1., NULL], 300), (2, [20., 2., 2.], 100), (3, [30., NULL, 1.], 200)]::Array(Tuple(UInt64, Array(Nullable(Float64)), UInt64)) AS series
SELECT timeSeriesLimitKMasks(2, s.1, s.3, s.2)
FROM (SELECT arrayJoin(series) AS s);
        )",
        R"(
[(1,[0,1,0]),(2,[1,1,1]),(3,[1,0,1])]
        )"
    }
    };
    FunctionDocumentation documentation_limitk = {description_limitk, syntax_limitk, arguments_limitk, parameters, returned_value, examples_limitk, introduced_in, category};

    factory.registerFunction("timeSeriesLimitKMasks",
        {createAggregateFunctionTimeSeriesTopKMasks<TimeSeriesTopKMasksKind::LimitK>, documentation_limitk});
}

}
