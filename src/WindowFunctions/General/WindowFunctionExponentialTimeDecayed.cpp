#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypesNumber.h>
#include <WindowFunctions/Common/WindowArguments.h>
#include <WindowFunctions/Common/WindowBounds.h>
#include <WindowFunctions/IGeneralWindowFunction.h>
#include <WindowFunctions/WindowFunctionFactory.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/assert_cast.h>
#include <Common/intExp10.h>

#include <cmath>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

constexpr size_t ARGUMENT_VALUE = 0;
constexpr size_t ARGUMENT_TIME = 1;

/// Float64 seconds since the epoch cannot hold sub-microsecond differences, so two `DateTime64` values are subtracted as ticks.
class TimeArgument
{
public:
    /// A time read once from the argument column: seconds for numbers and `DateTime`, ticks for `DateTime64`.
    struct Time
    {
        Float64 seconds = 0;
        Int64 ticks = 0;
    };

    TimeArgument(const DataTypes & argument_types, size_t argument_)
        : argument(argument_)
    {
        /// The arguments are checked after this.
        if (argument < argument_types.size() && isDateTime64(argument_types[argument]))
        {
            const auto scale = assert_cast<const DataTypeDateTime64 &>(*argument_types[argument]).getScale();
            ticks_per_second = intExp10(static_cast<int>(scale));
        }
    }

    /// Whether the times are `DateTime64` ticks. The functions are instantiated for both cases to keep the check out of the loops.
    [[nodiscard]] bool isTicks() const { return ticks_per_second != 0; }

    template <bool is_ticks>
    [[nodiscard]] Time at(const WindowArguments & arguments, Int64 row) const
    {
        const auto value = arguments.at(argument, row);
        if constexpr (is_ticks)
            return {.ticks = value.getInt()};
        else
            return {.seconds = value.getFloat64()};
    }

    /// `time` minus `back_time`, in seconds.
    template <bool is_ticks>
    [[nodiscard]] Float64 difference(const Time & time, const Time & back_time) const
    {
        if constexpr (is_ticks)
        {
            /// The difference of two `DateTime64(9)` values can overflow Int64.
            const Int128 ticks = static_cast<Int128>(time.ticks) - back_time.ticks;
            return static_cast<Float64>(ticks) / static_cast<Float64>(ticks_per_second);
        }
        else
            return time.seconds - back_time.seconds;
    }

    /// The time of `row` minus `back_time`, in seconds.
    template <bool is_ticks>
    [[nodiscard]] Float64 difference(const WindowArguments & arguments, Int64 row, const Time & back_time) const
    {
        return difference<is_ticks>(at<is_ticks>(arguments, row), back_time);
    }

private:
    const size_t argument;
    UInt64 ticks_per_second = 0;
};

struct DecayedSumState
{
    Int64 covered_start = 0;
    Int64 covered_end = 0;
    Float64 previous_sum = 0;
    TimeArgument::Time previous_time;
    bool rows_left = false;
    Float64 later_sum = 0;
    TimeArgument::Time later_time;
};

struct DecayedAvgState
{
    Int64 covered_start = 0;
    Int64 covered_end = 0;
    Float64 previous_sum = 0;
    Float64 previous_count = 0;
    TimeArgument::Time previous_time;
    bool rows_left = false;
    Float64 later_sum = 0;
    Float64 later_count = 0;
    TimeArgument::Time later_time;
};

Float64 getDecayLength(const Array & parameters, const String & name)
{
    if (parameters.size() != 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} takes exactly one parameter", name);

    return applyVisitor(FieldVisitorConvertToNumber<Float64>(), parameters[0]);
}

void checkTimeArgument(const DataTypes & argument_types, size_t index)
{
    if (!isNumber(argument_types[index]) && !isDateTime(argument_types[index]) && !isDateTime64(argument_types[index]))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument {} must be DateTime, DateTime64 or a number, '{}' given", index, argument_types[index]->getName());
}

void checkValueAndTimeArguments(const String & name, const DataTypes & argument_types)
{
    if (argument_types.size() != 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} takes exactly two arguments", name);

    if (!isNumber(argument_types[ARGUMENT_VALUE]))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument {} must be a number, '{}' given", ARGUMENT_VALUE, argument_types[ARGUMENT_VALUE]->getName());

    checkTimeArgument(argument_types, ARGUMENT_TIME);
}

Float64 argumentAt(const WindowArguments & arguments, size_t argument, Int64 row)
{
    return arguments.at(argument, row).getFloat64();
}

bool framesOverlap(Int64 covered_start, Int64 covered_end, Int64 start, Int64 end)
{
    return covered_start <= start && start < covered_end && covered_end <= end;
}

/// The later time in the direction of decay: weights relative to it are at most 1.
template <bool is_ticks>
TimeArgument::Time laterTime(const TimeArgument & time_argument, const TimeArgument::Time & time, const TimeArgument::Time & other, Float64 decay_length)
{
    /// `DateTime64` ticks are always finite.
    const bool finite = is_ticks || std::isfinite(other.seconds);
    return finite && time_argument.difference<is_ticks>(other, time) / decay_length > 0 ? other : time;
}

/// `decay` is exp() of a time difference, a positive number even when it rounds to 0 or to infinity.
Float64 applyDecay(Float64 value, Float64 decay)
{
    const Float64 product = value * decay;
    if (!std::isnan(product)) [[likely]]
        return product;
    return std::isnan(value) || std::isnan(decay) ? product : value;
}

class WindowFunctionExponentialTimeDecayedSum final : public IGeneralWindowFunction
{
public:
    WindowFunctionExponentialTimeDecayedSum(const String & name_, const DataTypes & argument_types_, const Array & parameters_)
        : IGeneralWindowFunction(name_, argument_types_, parameters_, make_intrusive<DataTypeFloat64>())
        , decay_length(getDecayLength(parameters_, name_))
        , time_argument(argument_types_, ARGUMENT_TIME)
    {
        checkValueAndTimeArguments(name_, argument_types);
    }

    [[nodiscard]] WindowFunctionRequirements getRequirements(const WindowDescription &) const override
    {
        return WindowFunctionRequirements{.frame_start = true, .frame_end = true};
    }

    [[nodiscard]] size_t sizeOfState() const override { return sizeof(DecayedSumState); }
    [[nodiscard]] size_t alignOfState() const override { return alignof(DecayedSumState); }
    void createState(char * place) const override { new (place) DecayedSumState(); }
    void resetPartition(char * place) const override { new (place) DecayedSumState(); }

    Int64 evaluate(char * place, const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) const override
    {
        if (time_argument.isTicks())
            return evaluateImpl<true>(place, bounds, arguments, result);
        return evaluateImpl<false>(place, bounds, arguments, result);
    }

private:
    template <bool is_ticks>
    Int64 evaluateImpl(char * place, const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) const
    {
        DecayedSumState & state = *reinterpret_cast<DecayedSumState *>(place);
        auto & data = assert_cast<ColumnFloat64 &>(result).getData();
        for (Int64 i = 0; i < bounds.rows; ++i)
        {
            const Int64 start = bounds.frame_start[i];
            const Int64 end = bounds.frame_end[i];
            Float64 sum = 0;
            if (start < end)
            {
                const TimeArgument::Time back_time = time_argument.at<is_ticks>(arguments, end - 1);
                if (framesOverlap(state.covered_start, state.covered_end, start, end))
                {
                    for (Int64 row = state.covered_start; row < start; ++row)
                        sum -= applyDecay(argumentAt(arguments, ARGUMENT_VALUE, row), std::exp(time_argument.difference<is_ticks>(arguments, row, back_time) / decay_length));
                    sum += applyDecay(state.previous_sum, std::exp(time_argument.difference<is_ticks>(state.previous_time, back_time) / decay_length));
                    for (Int64 row = state.covered_end; row < end; ++row)
                        sum += applyDecay(argumentAt(arguments, ARGUMENT_VALUE, row), std::exp(time_argument.difference<is_ticks>(arguments, row, back_time) / decay_length));
                }
                else
                {
                    for (Int64 row = start; row < end; ++row)
                        sum += applyDecay(argumentAt(arguments, ARGUMENT_VALUE, row), std::exp(time_argument.difference<is_ticks>(arguments, row, back_time) / decay_length));
                }
                state.previous_sum = sum;
                state.previous_time = back_time;
            }
            state.covered_start = start;
            state.covered_end = end;
            data.push_back(sum);
        }
        return state.covered_start;
    }

    const Float64 decay_length;
    const TimeArgument time_argument;
};

class WindowFunctionExponentialTimeDecayedMax final : public IGeneralWindowFunction
{
public:
    WindowFunctionExponentialTimeDecayedMax(const String & name_, const DataTypes & argument_types_, const Array & parameters_)
        : IGeneralWindowFunction(name_, argument_types_, parameters_, make_intrusive<DataTypeFloat64>())
        , decay_length(getDecayLength(parameters_, name_))
        , time_argument(argument_types_, ARGUMENT_TIME)
    {
        checkValueAndTimeArguments(name_, argument_types);
    }

    [[nodiscard]] WindowFunctionRequirements getRequirements(const WindowDescription &) const override
    {
        return WindowFunctionRequirements{.frame_start = true, .frame_end = true};
    }

    Int64 evaluate(char *, const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) const override
    {
        if (time_argument.isTicks())
            return evaluateImpl<true>(bounds, arguments, result);
        return evaluateImpl<false>(bounds, arguments, result);
    }

private:
    template <bool is_ticks>
    Int64 evaluateImpl(const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) const
    {
        auto & data = assert_cast<ColumnFloat64 &>(result).getData();
        for (Int64 i = 0; i < bounds.rows; ++i)
        {
            const Int64 start = bounds.frame_start[i];
            const Int64 end = bounds.frame_end[i];
            Float64 max = std::numeric_limits<Float64>::quiet_NaN();
            if (start < end)
            {
                max = -std::numeric_limits<Float64>::infinity();
                const TimeArgument::Time back_time = time_argument.at<is_ticks>(arguments, end - 1);
                for (Int64 row = start; row < end; ++row)
                {
                    const Float64 value = argumentAt(arguments, ARGUMENT_VALUE, row);
                    const Float64 time = time_argument.difference<is_ticks>(arguments, row, back_time);
                    if (value > max || time > 0 || max < 0)
                        max = std::max(applyDecay(value, std::exp(time / decay_length)), max);
                }
            }
            data.push_back(max);
        }
        return bounds.frame_start.back();
    }

    const Float64 decay_length;
    const TimeArgument time_argument;
};

class WindowFunctionExponentialTimeDecayedCount final : public IGeneralWindowFunction
{
public:
    WindowFunctionExponentialTimeDecayedCount(const String & name_, const DataTypes & argument_types_, const Array & parameters_)
        : IGeneralWindowFunction(name_, argument_types_, parameters_, make_intrusive<DataTypeFloat64>())
        , decay_length(getDecayLength(parameters_, name_))
        , time_argument(argument_types_, 0)
    {
        if (argument_types.size() != 1)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} takes exactly one argument", name_);

        checkTimeArgument(argument_types, 0);
    }

    [[nodiscard]] WindowFunctionRequirements getRequirements(const WindowDescription &) const override
    {
        return WindowFunctionRequirements{.frame_start = true, .frame_end = true};
    }

    [[nodiscard]] size_t sizeOfState() const override { return sizeof(DecayedSumState); }
    [[nodiscard]] size_t alignOfState() const override { return alignof(DecayedSumState); }
    void createState(char * place) const override { new (place) DecayedSumState(); }
    void resetPartition(char * place) const override { new (place) DecayedSumState(); }

    Int64 evaluate(char * place, const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) const override
    {
        if (time_argument.isTicks())
            return evaluateImpl<true>(place, bounds, arguments, result);
        return evaluateImpl<false>(place, bounds, arguments, result);
    }

private:
    template <bool is_ticks>
    Int64 evaluateImpl(char * place, const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) const
    {
        DecayedSumState & state = *reinterpret_cast<DecayedSumState *>(place);
        auto & data = assert_cast<ColumnFloat64 &>(result).getData();
        for (Int64 i = 0; i < bounds.rows; ++i)
        {
            const Int64 start = bounds.frame_start[i];
            const Int64 end = bounds.frame_end[i];
            Float64 count = 0;
            if (start < end)
            {
                const TimeArgument::Time back_time = time_argument.at<is_ticks>(arguments, end - 1);
                const bool overlap = framesOverlap(state.covered_start, state.covered_end, start, end);
                if (overlap)
                {
                    state.rows_left = state.rows_left || start != state.covered_start;
                    for (Int64 row = state.covered_start; row < start; ++row)
                        count -= std::exp(time_argument.difference<is_ticks>(arguments, row, back_time) / decay_length);
                    count += std::exp(time_argument.difference<is_ticks>(state.previous_time, back_time) / decay_length) * state.previous_sum;
                    for (Int64 row = state.covered_end; row < end; ++row)
                        count += std::exp(time_argument.difference<is_ticks>(arguments, row, back_time) / decay_length);
                }
                else
                {
                    state.rows_left = false;
                    for (Int64 row = start; row < end; ++row)
                        count += std::exp(time_argument.difference<is_ticks>(arguments, row, back_time) / decay_length);
                }
                /// Until a row leaves the frame, a count that overflows is also kept relative to the latest time of its rows.
                const bool later = !std::isfinite(count) && !state.rows_left;
                if (later)
                {
                    /// The later count is up to date when the previous count overflowed too.
                    const bool incremental = overlap && !std::isfinite(state.previous_sum);
                    const Int64 first_row = incremental ? state.covered_end : start;
                    TimeArgument::Time later_time = incremental ? laterTime<is_ticks>(time_argument, back_time, state.later_time, decay_length) : back_time;
                    for (Int64 row = first_row; row < end; ++row)
                        later_time = laterTime<is_ticks>(time_argument, later_time, time_argument.at<is_ticks>(arguments, row), decay_length);
                    Float64 later_count = incremental ? std::exp(time_argument.difference<is_ticks>(state.later_time, later_time) / decay_length) * state.later_sum : 0;
                    for (Int64 row = first_row; row < end; ++row)
                        later_count += std::exp(time_argument.difference<is_ticks>(arguments, row, later_time) / decay_length);
                    state.later_sum = later_count;
                    state.later_time = later_time;
                }
                state.previous_sum = count;
                state.previous_time = back_time;
                if (later)
                    count = state.later_sum * std::exp(time_argument.difference<is_ticks>(state.later_time, back_time) / decay_length);
            }
            state.covered_start = start;
            state.covered_end = end;
            data.push_back(count);
        }
        return state.covered_start;
    }

    const Float64 decay_length;
    const TimeArgument time_argument;
};

class WindowFunctionExponentialTimeDecayedAvg final : public IGeneralWindowFunction
{
public:
    WindowFunctionExponentialTimeDecayedAvg(const String & name_, const DataTypes & argument_types_, const Array & parameters_)
        : IGeneralWindowFunction(name_, argument_types_, parameters_, make_intrusive<DataTypeFloat64>())
        , decay_length(getDecayLength(parameters_, name_))
        , time_argument(argument_types_, ARGUMENT_TIME)
    {
        checkValueAndTimeArguments(name_, argument_types);
    }

    [[nodiscard]] WindowFunctionRequirements getRequirements(const WindowDescription &) const override
    {
        return WindowFunctionRequirements{.frame_start = true, .frame_end = true};
    }

    [[nodiscard]] size_t sizeOfState() const override { return sizeof(DecayedAvgState); }
    [[nodiscard]] size_t alignOfState() const override { return alignof(DecayedAvgState); }
    void createState(char * place) const override { new (place) DecayedAvgState(); }
    void resetPartition(char * place) const override { new (place) DecayedAvgState(); }

    Int64 evaluate(char * place, const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) const override
    {
        if (time_argument.isTicks())
            return evaluateImpl<true>(place, bounds, arguments, result);
        return evaluateImpl<false>(place, bounds, arguments, result);
    }

private:
    template <bool is_ticks>
    Int64 evaluateImpl(char * place, const WindowBounds & bounds, const WindowArguments & arguments, IColumn & result) const
    {
        DecayedAvgState & state = *reinterpret_cast<DecayedAvgState *>(place);
        auto & data = assert_cast<ColumnFloat64 &>(result).getData();
        for (Int64 i = 0; i < bounds.rows; ++i)
        {
            const Int64 start = bounds.frame_start[i];
            const Int64 end = bounds.frame_end[i];
            Float64 avg = std::numeric_limits<Float64>::quiet_NaN();
            if (start < end)
            {
                Float64 sum = 0;
                Float64 count = 0;
                const TimeArgument::Time back_time = time_argument.at<is_ticks>(arguments, end - 1);
                const bool overlap = framesOverlap(state.covered_start, state.covered_end, start, end);
                if (overlap)
                {
                    state.rows_left = state.rows_left || start != state.covered_start;
                    for (Int64 row = state.covered_start; row < start; ++row)
                    {
                        const Float64 decay = std::exp(time_argument.difference<is_ticks>(arguments, row, back_time) / decay_length);
                        sum -= applyDecay(argumentAt(arguments, ARGUMENT_VALUE, row), decay);
                        count -= decay;
                    }
                    const Float64 decay = std::exp(time_argument.difference<is_ticks>(state.previous_time, back_time) / decay_length);
                    sum += applyDecay(state.previous_sum, decay);
                    count += decay * state.previous_count;
                    for (Int64 row = state.covered_end; row < end; ++row)
                    {
                        const Float64 row_decay = std::exp(time_argument.difference<is_ticks>(arguments, row, back_time) / decay_length);
                        sum += applyDecay(argumentAt(arguments, ARGUMENT_VALUE, row), row_decay);
                        count += row_decay;
                    }
                }
                else
                {
                    state.rows_left = false;
                    for (Int64 row = start; row < end; ++row)
                    {
                        const Float64 decay = std::exp(time_argument.difference<is_ticks>(arguments, row, back_time) / decay_length);
                        sum += applyDecay(argumentAt(arguments, ARGUMENT_VALUE, row), decay);
                        count += decay;
                    }
                }
                /// Until a row leaves the frame, totals that overflow are also kept relative to the latest time of its rows.
                const bool later = (!std::isfinite(sum) || !std::isfinite(count)) && !state.rows_left;
                if (later)
                {
                    /// The later totals are up to date when the previous totals overflowed too.
                    const bool incremental = overlap && !(std::isfinite(state.previous_sum) && std::isfinite(state.previous_count));
                    const Int64 first_row = incremental ? state.covered_end : start;
                    TimeArgument::Time later_time = incremental ? laterTime<is_ticks>(time_argument, back_time, state.later_time, decay_length) : back_time;
                    for (Int64 row = first_row; row < end; ++row)
                        later_time = laterTime<is_ticks>(time_argument, later_time, time_argument.at<is_ticks>(arguments, row), decay_length);
                    Float64 later_sum = 0;
                    Float64 later_count = 0;
                    if (incremental)
                    {
                        const Float64 decay = std::exp(time_argument.difference<is_ticks>(state.later_time, later_time) / decay_length);
                        later_sum = applyDecay(state.later_sum, decay);
                        later_count = decay * state.later_count;
                    }
                    for (Int64 row = first_row; row < end; ++row)
                    {
                        const Float64 decay = std::exp(time_argument.difference<is_ticks>(arguments, row, later_time) / decay_length);
                        later_sum += applyDecay(argumentAt(arguments, ARGUMENT_VALUE, row), decay);
                        later_count += decay;
                    }
                    state.later_sum = later_sum;
                    state.later_count = later_count;
                    state.later_time = later_time;
                }
                state.previous_sum = sum;
                state.previous_count = count;
                state.previous_time = back_time;
                avg = sum / count;
                /// An infinite value keeps the sum infinite at any reference: then the later totals are used only if the count overflowed.
                if (later && (!std::isfinite(count) || std::isfinite(state.later_sum)))
                    avg = state.later_sum / state.later_count;
            }
            state.covered_start = start;
            state.covered_end = end;
            data.push_back(avg);
        }
        return state.covered_start;
    }

    const Float64 decay_length;
    const TimeArgument time_argument;
};

}

void registerWindowFunctionsExponentialTimeDecayed(WindowFunctionFactory & factory);
void registerWindowFunctionsExponentialTimeDecayed(WindowFunctionFactory & factory)
{
    FunctionDocumentation::Description exponentialTimeDecayedSum_description = R"(
Returns the sum of exponentially smoothed moving average values of a time series at the index `t` in time.
    )";
    FunctionDocumentation::Syntax exponentialTimeDecayedSum_syntax = "exponentialTimeDecayedSum(x)(v, t)";
    FunctionDocumentation::Arguments exponentialTimeDecayedSum_arguments = {
        {"v", "Value.", {"(U)Int*", "Float*", "Decimal"}},
        {"t", "Time.", {"(U)Int*", "Float*", "Decimal", "DateTime", "DateTime64"}}
    };
    FunctionDocumentation::Parameters exponentialTimeDecayedSum_parameters = {
        {"x", "Time difference required for a value's weight to decay to 1/e.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::ReturnedValue exponentialTimeDecayedSum_returned_value = {"Returns the sum of exponentially smoothed moving average values at the given point in time.", {"Float64"}};
    FunctionDocumentation::Examples exponentialTimeDecayedSum_examples = {
    {
        "Window function usage with visual representation",
        R"(
SELECT
    value,
    time,
    round(exp_smooth, 3),
    bar(exp_smooth, 0, 10, 50) AS bar
FROM
    (
    SELECT
    (number = 0) OR (number >= 25) AS value,
    number AS time,
    exponentialTimeDecayedSum(10)(value, time) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS exp_smooth
    FROM numbers(50)
    );
        )",
        R"(
┌─value─┬─time─┬─round(exp_smooth, 3)─┬─bar───────────────────────────────────────────────┐
│     1 │    0 │                    1 │ █████                                             │
│     0 │    1 │                0.905 │ ████▌                                             │
│     0 │    2 │                0.819 │ ████                                              │
│     0 │    3 │                0.741 │ ███▋                                              │
│     0 │    4 │                 0.67 │ ███▎                                              │
│     0 │    5 │                0.607 │ ███                                               │
│     0 │    6 │                0.549 │ ██▋                                               │
│     0 │    7 │                0.497 │ ██▍                                               │
│     0 │    8 │                0.449 │ ██▏                                               │
│     0 │    9 │                0.407 │ ██                                                │
│     0 │   10 │                0.368 │ █▊                                                │
│     0 │   11 │                0.333 │ █▋                                                │
│     0 │   12 │                0.301 │ █▌                                                │
│     0 │   13 │                0.273 │ █▎                                                │
│     0 │   14 │                0.247 │ █▏                                                │
│     0 │   15 │                0.223 │ █                                                 │
│     0 │   16 │                0.202 │ █                                                 │
│     0 │   17 │                0.183 │ ▉                                                 │
│     0 │   18 │                0.165 │ ▊                                                 │
│     0 │   19 │                 0.15 │ ▋                                                 │
│     0 │   20 │                0.135 │ ▋                                                 │
│     0 │   21 │                0.122 │ ▌                                                 │
│     0 │   22 │                0.111 │ ▌                                                 │
│     0 │   23 │                  0.1 │ ▌                                                 │
│     0 │   24 │                0.091 │ ▍                                                 │
│     1 │   25 │                1.082 │ █████▍                                            │
│     1 │   26 │                1.979 │ █████████▉                                        │
│     1 │   27 │                2.791 │ █████████████▉                                    │
│     1 │   28 │                3.525 │ █████████████████▋                                │
│     1 │   29 │                 4.19 │ ████████████████████▉                             │
│     1 │   30 │                4.791 │ ███████████████████████▉                          │
│     1 │   31 │                5.335 │ ██████████████████████████▋                       │
│     1 │   32 │                5.827 │ █████████████████████████████▏                    │
│     1 │   33 │                6.273 │ ███████████████████████████████▎                  │
│     1 │   34 │                6.676 │ █████████████████████████████████▍                │
│     1 │   35 │                7.041 │ ███████████████████████████████████▏              │
│     1 │   36 │                7.371 │ ████████████████████████████████████▊             │
│     1 │   37 │                7.669 │ ██████████████████████████████████████▎           │
│     1 │   38 │                7.939 │ ███████████████████████████████████████▋          │
│     1 │   39 │                8.184 │ ████████████████████████████████████████▉         │
│     1 │   40 │                8.405 │ ██████████████████████████████████████████        │
│     1 │   41 │                8.605 │ ███████████████████████████████████████████       │
│     1 │   42 │                8.786 │ ███████████████████████████████████████████▉      │
│     1 │   43 │                 8.95 │ ████████████████████████████████████████████▊     │
│     1 │   44 │                9.098 │ █████████████████████████████████████████████▍    │
│     1 │   45 │                9.233 │ ██████████████████████████████████████████████▏   │
│     1 │   46 │                9.354 │ ██████████████████████████████████████████████▊   │
│     1 │   47 │                9.464 │ ███████████████████████████████████████████████▎  │
│     1 │   48 │                9.563 │ ███████████████████████████████████████████████▊  │
│     1 │   49 │                9.653 │ ████████████████████████████████████████████████▎ │
└───────┴──────┴──────────────────────┴───────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::Category exponentialTimeDecayedSum_category = FunctionDocumentation::Category::WindowFunction;
    FunctionDocumentation::IntroducedIn exponentialTimeDecayedSum_introduced_in = {21, 12};
    FunctionDocumentation exponentialTimeDecayedSum_documentation = {exponentialTimeDecayedSum_description, exponentialTimeDecayedSum_syntax, exponentialTimeDecayedSum_arguments, exponentialTimeDecayedSum_parameters, exponentialTimeDecayedSum_returned_value, exponentialTimeDecayedSum_examples, exponentialTimeDecayedSum_introduced_in, exponentialTimeDecayedSum_category};
    factory.registerFunction("exponentialTimeDecayedSum", {[](const std::string & name,
            const DataTypes & argument_types, const Array & parameters, const Settings *)
        {
            return std::make_shared<WindowFunctionExponentialTimeDecayedSum>(name, argument_types, parameters);
        }, exponentialTimeDecayedSum_documentation});

    FunctionDocumentation::Description exponentialTimeDecayedMax_description = R"(
Returns the maximum of the computed exponentially smoothed moving average at index `t` in time with that at `t-1`.
    )";
    FunctionDocumentation::Syntax exponentialTimeDecayedMax_syntax = "exponentialTimeDecayedMax(x)(value, timeunit)";
    FunctionDocumentation::Arguments exponentialTimeDecayedMax_arguments = {
        {"value", "Value.", {"(U)Int*", "Float*", "Decimal"}},
        {"timeunit", "Timeunit.", {"(U)Int*", "Float*", "Decimal", "DateTime", "DateTime64"}}
    };
    FunctionDocumentation::Parameters exponentialTimeDecayedMax_parameters = {
        {"x", "Half-life period.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::ReturnedValue exponentialTimeDecayedMax_returned_value = {"Returns the maximum of the exponentially smoothed weighted moving average at `t` and `t-1`.", {"Float64"}};
    FunctionDocumentation::Examples exponentialTimeDecayedMax_examples = {
    {
        "Window function usage with visual representation",
        R"(
SELECT
    value,
    time,
    round(exp_smooth, 3),
    bar(exp_smooth, 0, 5, 50) AS bar
FROM
    (
    SELECT
    (number = 0) OR (number >= 25) AS value,
    number AS time,
    exponentialTimeDecayedMax(10)(value, time) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS exp_smooth
    FROM numbers(50)
    );
        )",
        R"(
┌─value─┬─time─┬─round(exp_smooth, 3)─┬─bar────────┐
│     1 │    0 │                    1 │ ██████████ │
│     0 │    1 │                0.905 │ █████████  │
│     0 │    2 │                0.819 │ ████████▏  │
│     0 │    3 │                0.741 │ ███████▍   │
│     0 │    4 │                 0.67 │ ██████▋    │
│     0 │    5 │                0.607 │ ██████     │
│     0 │    6 │                0.549 │ █████▍     │
│     0 │    7 │                0.497 │ ████▉      │
│     0 │    8 │                0.449 │ ████▍      │
│     0 │    9 │                0.407 │ ████       │
│     0 │   10 │                0.368 │ ███▋       │
│     0 │   11 │                0.333 │ ███▎       │
│     0 │   12 │                0.301 │ ███        │
│     0 │   13 │                0.273 │ ██▋        │
│     0 │   14 │                0.247 │ ██▍        │
│     0 │   15 │                0.223 │ ██▏        │
│     0 │   16 │                0.202 │ ██         │
│     0 │   17 │                0.183 │ █▊         │
│     0 │   18 │                0.165 │ █▋         │
│     0 │   19 │                 0.15 │ █▍         │
│     0 │   20 │                0.135 │ █▎         │
│     0 │   21 │                0.122 │ █▏         │
│     0 │   22 │                0.111 │ █          │
│     0 │   23 │                  0.1 │ █          │
│     0 │   24 │                0.091 │ ▉          │
│     1 │   25 │                    1 │ ██████████ │
│     1 │   26 │                    1 │ ██████████ │
│     1 │   27 │                    1 │ ██████████ │
│     1 │   28 │                    1 │ ██████████ │
│     1 │   29 │                    1 │ ██████████ │
│     1 │   30 │                    1 │ ██████████ │
│     1 │   31 │                    1 │ ██████████ │
│     1 │   32 │                    1 │ ██████████ │
│     1 │   33 │                    1 │ ██████████ │
│     1 │   34 │                    1 │ ██████████ │
│     1 │   35 │                    1 │ ██████████ │
│     1 │   36 │                    1 │ ██████████ │
│     1 │   37 │                    1 │ ██████████ │
│     1 │   38 │                    1 │ ██████████ │
│     1 │   39 │                    1 │ ██████████ │
│     1 │   40 │                    1 │ ██████████ │
│     1 │   41 │                    1 │ ██████████ │
│     1 │   42 │                    1 │ ██████████ │
│     1 │   43 │                    1 │ ██████████ │
│     1 │   44 │                    1 │ ██████████ │
│     1 │   45 │                    1 │ ██████████ │
│     1 │   46 │                    1 │ ██████████ │
│     1 │   47 │                    1 │ ██████████ │
│     1 │   48 │                    1 │ ██████████ │
│     1 │   49 │                    1 │ ██████████ │
└───────┴──────┴──────────────────────┴────────────┘
        )"
    }
    };
    FunctionDocumentation::Category exponentialTimeDecayedMax_category = FunctionDocumentation::Category::WindowFunction;
    FunctionDocumentation::IntroducedIn exponentialTimeDecayedMax_introduced_in = {21, 12};
    FunctionDocumentation exponentialTimeDecayedMax_documentation = {exponentialTimeDecayedMax_description, exponentialTimeDecayedMax_syntax, exponentialTimeDecayedMax_arguments, exponentialTimeDecayedMax_parameters, exponentialTimeDecayedMax_returned_value, exponentialTimeDecayedMax_examples, exponentialTimeDecayedMax_introduced_in, exponentialTimeDecayedMax_category};
    factory.registerFunction("exponentialTimeDecayedMax", {[](const std::string & name,
            const DataTypes & argument_types, const Array & parameters, const Settings *)
        {
            return std::make_shared<WindowFunctionExponentialTimeDecayedMax>(name, argument_types, parameters);
        }, exponentialTimeDecayedMax_documentation});

    FunctionDocumentation::Description exponentialTimeDecayedCount_description = R"(
Returns the cumulative exponential decay over a time series at the index `t` in time.
    )";
    FunctionDocumentation::Syntax exponentialTimeDecayedCount_syntax = "exponentialTimeDecayedCount(x)(t)";
    FunctionDocumentation::Arguments exponentialTimeDecayedCount_arguments = {
        {"t", "Time.", {"(U)Int*", "Float*", "Decimal", "DateTime", "DateTime64"}}
    };
    FunctionDocumentation::Parameters exponentialTimeDecayedCount_parameters = {
        {"x", "Half-life period.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::ReturnedValue exponentialTimeDecayedCount_returned_value = {"Returns the cumulative exponential decay at the given point in time.", {"Float64"}};
    FunctionDocumentation::Examples exponentialTimeDecayedCount_examples = {
    {
        "Window function usage with visual representation",
        R"(
SELECT
    value,
    time,
    round(exp_smooth, 3),
    bar(exp_smooth, 0, 20, 50) AS bar
FROM
(
    SELECT
        (number % 5) = 0 AS value,
        number AS time,
        exponentialTimeDecayedCount(10)(time) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS exp_smooth
    FROM numbers(50)
)
        )",
        R"(
┌─value─┬─time─┬─round(exp_smooth, 3)─┬─bar────────────────────────┐
│     1 │    0 │                    1 │ ██▌                        │
│     0 │    1 │                1.905 │ ████▊                      │
│     0 │    2 │                2.724 │ ██████▊                    │
│     0 │    3 │                3.464 │ ████████▋                  │
│     0 │    4 │                4.135 │ ██████████▎                │
│     1 │    5 │                4.741 │ ███████████▊               │
│     0 │    6 │                 5.29 │ █████████████▏             │
│     0 │    7 │                5.787 │ ██████████████▍            │
│     0 │    8 │                6.236 │ ███████████████▌           │
│     0 │    9 │                6.643 │ ████████████████▌          │
│     1 │   10 │                 7.01 │ █████████████████▌         │
│     0 │   11 │                7.343 │ ██████████████████▎        │
│     0 │   12 │                7.644 │ ███████████████████        │
│     0 │   13 │                7.917 │ ███████████████████▊       │
│     0 │   14 │                8.164 │ ████████████████████▍      │
│     1 │   15 │                8.387 │ ████████████████████▉      │
│     0 │   16 │                8.589 │ █████████████████████▍     │
│     0 │   17 │                8.771 │ █████████████████████▉     │
│     0 │   18 │                8.937 │ ██████████████████████▎    │
│     0 │   19 │                9.086 │ ██████████████████████▋    │
│     1 │   20 │                9.222 │ ███████████████████████    │
│     0 │   21 │                9.344 │ ███████████████████████▎   │
│     0 │   22 │                9.455 │ ███████████████████████▋   │
│     0 │   23 │                9.555 │ ███████████████████████▉   │
│     0 │   24 │                9.646 │ ████████████████████████   │
│     1 │   25 │                9.728 │ ████████████████████████▎  │
│     0 │   26 │                9.802 │ ████████████████████████▌  │
│     0 │   27 │                9.869 │ ████████████████████████▋  │
│     0 │   28 │                 9.93 │ ████████████████████████▊  │
│     0 │   29 │                9.985 │ ████████████████████████▉  │
│     1 │   30 │               10.035 │ █████████████████████████  │
│     0 │   31 │                10.08 │ █████████████████████████▏ │
│     0 │   32 │               10.121 │ █████████████████████████▎ │
│     0 │   33 │               10.158 │ █████████████████████████▍ │
│     0 │   34 │               10.191 │ █████████████████████████▍ │
│     1 │   35 │               10.221 │ █████████████████████████▌ │
│     0 │   36 │               10.249 │ █████████████████████████▌ │
│     0 │   37 │               10.273 │ █████████████████████████▋ │
│     0 │   38 │               10.296 │ █████████████████████████▋ │
│     0 │   39 │               10.316 │ █████████████████████████▊ │
│     1 │   40 │               10.334 │ █████████████████████████▊ │
│     0 │   41 │               10.351 │ █████████████████████████▉ │
│     0 │   42 │               10.366 │ █████████████████████████▉ │
│     0 │   43 │               10.379 │ █████████████████████████▉ │
│     0 │   44 │               10.392 │ █████████████████████████▉ │
│     1 │   45 │               10.403 │ ██████████████████████████ │
│     0 │   46 │               10.413 │ ██████████████████████████ │
│     0 │   47 │               10.422 │ ██████████████████████████ │
│     0 │   48 │                10.43 │ ██████████████████████████ │
│     0 │   49 │               10.438 │ ██████████████████████████ │
└───────┴──────┴──────────────────────┴────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::Category exponentialTimeDecayedCount_category = FunctionDocumentation::Category::WindowFunction;
    FunctionDocumentation::IntroducedIn exponentialTimeDecayedCount_introduced_in = {21, 12};
    FunctionDocumentation exponentialTimeDecayedCount_documentation = {exponentialTimeDecayedCount_description, exponentialTimeDecayedCount_syntax, exponentialTimeDecayedCount_arguments, exponentialTimeDecayedCount_parameters, exponentialTimeDecayedCount_returned_value, exponentialTimeDecayedCount_examples, exponentialTimeDecayedCount_introduced_in, exponentialTimeDecayedCount_category};
    factory.registerFunction("exponentialTimeDecayedCount", {[](const std::string & name,
            const DataTypes & argument_types, const Array & parameters, const Settings *)
        {
            return std::make_shared<WindowFunctionExponentialTimeDecayedCount>(name, argument_types, parameters);
        }, exponentialTimeDecayedCount_documentation});

    FunctionDocumentation::Description exponentialTimeDecayedAvg_description = R"(
Returns the exponentially smoothed weighted moving average of values of a time series at point `t` in time.
    )";
    FunctionDocumentation::Syntax exponentialTimeDecayedAvg_syntax = "exponentialTimeDecayedAvg(x)(v, t)";
    FunctionDocumentation::Arguments exponentialTimeDecayedAvg_arguments = {
        {"v", "Value.", {"(U)Int*", "Float*", "Decimal"}},
        {"t", "Time.", {"(U)Int*", "Float*", "Decimal", "DateTime", "DateTime64"}}
    };
    FunctionDocumentation::Parameters exponentialTimeDecayedAvg_parameters = {
        {"x", "Half-life period.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::ReturnedValue exponentialTimeDecayedAvg_returned_value = {"Returns an exponentially smoothed weighted moving average at index `t` in time.", {"Float64"}};
    FunctionDocumentation::Examples exponentialTimeDecayedAvg_examples = {
    {
        "Window function usage with visual representation",
        R"(
SELECT
    value,
    time,
    round(exp_smooth, 3),
    bar(exp_smooth, 0, 5, 50) AS bar
FROM
    (
    SELECT
    (number = 0) OR (number >= 25) AS value,
    number AS time,
    exponentialTimeDecayedAvg(10)(value, time) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS exp_smooth
    FROM numbers(50)
    )
        )",
        R"(
┌─value─┬─time─┬─round(exp_smooth, 3)─┬─bar────────┐
│     1 │    0 │                    1 │ ██████████ │
│     0 │    1 │                0.475 │ ████▊      │
│     0 │    2 │                0.301 │ ███        │
│     0 │    3 │                0.214 │ ██▏        │
│     0 │    4 │                0.162 │ █▌         │
│     0 │    5 │                0.128 │ █▎         │
│     0 │    6 │                0.104 │ █          │
│     0 │    7 │                0.086 │ ▊          │
│     0 │    8 │                0.072 │ ▋          │
│     0 │    9 │                0.061 │ ▌          │
│     0 │   10 │                0.052 │ ▌          │
│     0 │   11 │                0.045 │ ▍          │
│     0 │   12 │                0.039 │ ▍          │
│     0 │   13 │                0.034 │ ▎          │
│     0 │   14 │                 0.03 │ ▎          │
│     0 │   15 │                0.027 │ ▎          │
│     0 │   16 │                0.024 │ ▏          │
│     0 │   17 │                0.021 │ ▏          │
│     0 │   18 │                0.018 │ ▏          │
│     0 │   19 │                0.016 │ ▏          │
│     0 │   20 │                0.015 │ ▏          │
│     0 │   21 │                0.013 │ ▏          │
│     0 │   22 │                0.012 │            │
│     0 │   23 │                 0.01 │            │
│     0 │   24 │                0.009 │            │
│     1 │   25 │                0.111 │ █          │
│     1 │   26 │                0.202 │ ██         │
│     1 │   27 │                0.283 │ ██▊        │
│     1 │   28 │                0.355 │ ███▌       │
│     1 │   29 │                 0.42 │ ████▏      │
│     1 │   30 │                0.477 │ ████▊      │
│     1 │   31 │                0.529 │ █████▎     │
│     1 │   32 │                0.576 │ █████▊     │
│     1 │   33 │                0.618 │ ██████▏    │
│     1 │   34 │                0.655 │ ██████▌    │
│     1 │   35 │                0.689 │ ██████▉    │
│     1 │   36 │                0.719 │ ███████▏   │
│     1 │   37 │                0.747 │ ███████▍   │
│     1 │   38 │                0.771 │ ███████▋   │
│     1 │   39 │                0.793 │ ███████▉   │
│     1 │   40 │                0.813 │ ████████▏  │
│     1 │   41 │                0.831 │ ████████▎  │
│     1 │   42 │                0.848 │ ████████▍  │
│     1 │   43 │                0.862 │ ████████▌  │
│     1 │   44 │                0.876 │ ████████▊  │
│     1 │   45 │                0.888 │ ████████▉  │
│     1 │   46 │                0.898 │ ████████▉  │
│     1 │   47 │                0.908 │ █████████  │
│     1 │   48 │                0.917 │ █████████▏ │
│     1 │   49 │                0.925 │ █████████▏ │
└───────┴──────┴──────────────────────┴────────────┘
        )"
    }
    };
    FunctionDocumentation::Category exponentialTimeDecayedAvg_category = FunctionDocumentation::Category::WindowFunction;
    FunctionDocumentation::IntroducedIn exponentialTimeDecayedAvg_introduced_in = {21, 12};
    FunctionDocumentation exponentialTimeDecayedAvg_documentation = {exponentialTimeDecayedAvg_description, exponentialTimeDecayedAvg_syntax, exponentialTimeDecayedAvg_arguments, exponentialTimeDecayedAvg_parameters, exponentialTimeDecayedAvg_returned_value, exponentialTimeDecayedAvg_examples, exponentialTimeDecayedAvg_introduced_in, exponentialTimeDecayedAvg_category};
    factory.registerFunction("exponentialTimeDecayedAvg", {[](const std::string & name,
            const DataTypes & argument_types, const Array & parameters, const Settings *)
        {
            return std::make_shared<WindowFunctionExponentialTimeDecayedAvg>(name, argument_types, parameters);
        }, exponentialTimeDecayedAvg_documentation});
}

}
