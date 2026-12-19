#include <algorithm>

#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionSparkbar.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <Core/AccurateComparison.h>
#include <base/arithmeticOverflow.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

/// Extract a signed x-axis bound from a parameter `Field`. A non-negative literal is stored as
/// `UInt64` and a negative one as `Int64`, so both variants have to be accepted. The value is
/// range-checked against the target type before narrowing: without the check an out-of-range
/// literal would wrap modulo `2^N` and silently bucket a completely different range.
template <typename T>
T getSignedBound(const Field & param, std::string_view param_name, const IDataType & key_type, const String & combinator_name)
{
    T result = 0;

    Int64 as_int = 0;
    if (param.tryGet<Int64>(as_int))
    {
        if (accurate::convertNumeric<Int64, T, false>(as_int, result))
            return result;
    }
    else
    {
        const UInt64 as_uint = param.safeGet<UInt64>();
        if (accurate::convertNumeric<UInt64, T, false>(as_uint, result))
            return result;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Parameter {} of aggregate function with {} suffix is out of range of the x-axis type {}",
        param_name, combinator_name, key_type.getName());
}

class AggregateFunctionCombinatorSparkbar final : public IAggregateFunctionCombinator
{
public:
    [[nodiscard]] String getName() const override
    {
        return "Sparkbar";
    }

    [[nodiscard]] DataTypes transformArguments(const DataTypes & arguments) const override
    {
        if (arguments.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Incorrect number of arguments for aggregate function with {} suffix. "
                "At least one argument (bucket key) is required",
                getName());

        /// Remove the first argument (bucket key); pass the rest to the nested function.
        return DataTypes(arguments.begin() + 1, arguments.end());
    }

    /// The rows are passed to the nested states of the buckets one by one, so the forwarded `Variant` arguments that
    /// the nested function does not support are converted around the combinator, once for the whole block.
    /// Otherwise the adapter applied to the nested function would cast a one-row column for every row.
    [[nodiscard]] VariantArgumentsOfNestedFunction getVariantArgumentsOfNestedFunction() const override
    {
        return VariantArgumentsOfNestedFunction::ConvertedAround;
    }

    /// The nested argument `i` is the argument `i + 1` of the combined function: the first one is the bucket key.
    void convertVariantArgumentsAround(
        DataTypes & arguments, const DataTypes & nested_arguments, const DataTypes & converted_nested_arguments) const override
    {
        for (size_t i = 0; i < nested_arguments.size(); ++i)
        {
            if (converted_nested_arguments[i]->equals(*nested_arguments[i]))
                continue;
            chassert(i + 1 < arguments.size() && arguments[i + 1]->equals(*nested_arguments[i]));
            arguments[i + 1] = converted_nested_arguments[i];
        }
    }

    [[nodiscard]] Array transformParameters(const Array & params) const override
    {
        if (params.size() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Aggregate function with {} suffix requires at least 3 parameters: "
                "(..., width, begin_x, end_x), got {}",
                getName(), params.size());

        /// The last 3 parameters (width, begin_x, end_x) are consumed by the combinator;
        /// any leading parameters are forwarded to the nested function (e.g. the quantile
        /// level in `quantileSparkbar(0.9, width, begin_x, end_x)`).
        return Array(params.begin(), params.end() - 3);
    }

    /// The combinator always renders a `String`, whatever the nested function's null semantics are:
    /// when only `NULL`s were aggregated, the result is the empty sparkbar. Without this, the `Null`
    /// combinator would consult the *nested* function's `returns_default_when_only_null` property
    /// (`avg`'s, for example, is false) and wrap the sparkbar into `Nullable(String)`, returning `NULL`
    /// instead of the empty sparkbar. Since the factory passes the transformed properties to the outer
    /// combinators, the contract also holds for compositions like `avgSparkbarIf` and `avgSparkbarDistinct`.
    void transformProperties(AggregateFunctionProperties & properties) const override
    {
        properties.returns_default_when_only_null = true;
    }

    [[nodiscard]] AggregateFunctionPtr transformAggregateFunction(
        const AggregateFunctionPtr & nested_function,
        const AggregateFunctionProperties &,
        const DataTypes & arguments,
        const Array & params) const override
    {
        if (arguments.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Incorrect number of arguments for aggregate function with {} suffix. "
                "At least one argument (bucket key) is required",
                getName());

        if (params.size() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Aggregate function with {} suffix requires at least 3 parameters: "
                "(..., width, begin_x, end_x), got {}",
                getName(), params.size());

        /// The last 3 parameters belong to the combinator; the rest are the nested function's
        /// own parameters and are kept in `params` for the nested function's state.
        const size_t n = params.size();
        const size_t width = params[n - 3].safeGet<UInt64>();

        /// Validate that the nested function returns a numeric type that sparkbar
        /// rendering can scale into bar levels. Non-numeric return types
        /// (e.g. String, Array) cannot be visualised and must be rejected early.
        /// Nullable(<numeric>) is accepted: the Nullable wrapper is stripped before
        /// the numeric check, so compositions like avgOrNullSparkbar work correctly.
        /// `Nullable(Nothing)` is accepted too: it is the result of `nothingNull`, which the factory
        /// substitutes for the nested function when a forwarded argument is a bare `NULL`
        /// (`avgSparkbar(...)(x, NULL)`). Every bucket of such a function is `NULL`, so the
        /// sparkbar is empty.
        {
            WhichDataType result_which{removeNullable(nested_function->getResultType())};
            if (!result_which.isNumber() && !result_which.isNothing())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Aggregate function with {} suffix requires a nested function that returns "
                    "a numeric type, but '{}' returns {}",
                    getName(), nested_function->getName(), nested_function->getResultType()->getName());
        }

        /// The bucket key may arrive here still wrapped in `Nullable`. `AggregateFunctionFactory::get`
        /// normally strips `Nullable` from every argument and wraps the whole function into the `Null`
        /// combinator, but it skips that step for nested functions whose properties set
        /// `is_window_function` (`anyRespectNulls`, `anyLastRespectNulls`, ...), because those handle
        /// `NULL`s in their own arguments themselves. The key is not their argument, though, so the
        /// combinator has to handle a `NULL` key on its own: rows with a `NULL` key are skipped in `add`.
        /// A bare `NULL` key (`Nullable(Nothing)`) skips every row, so it is accepted with any bounds the
        /// typed axes accept: unsigned, signed, or `DateTime64` ones, chosen by the kind of the bounds.
        const DataTypePtr key_type = removeNullable(arguments[0]);
        WhichDataType which{key_type};

        /// A bare `NULL` key whose two bounds are non-negative integers takes the unsigned path, whatever the
        /// kind of the fields (`UInt64` for literals, `Int64` for `toInt64(0)`): otherwise a valid `UInt64` upper
        /// bound above the `Int64` range would be rejected.
        const auto is_non_negative_integer = [](const Field & field)
        {
            return field.getType() == Field::Types::UInt64
                || (field.getType() == Field::Types::Int64 && field.safeGet<Int64>() >= 0);
        };
        const bool nothing_with_unsigned_bounds = which.isNothing()
            && is_non_negative_integer(params[n - 2])
            && is_non_negative_integer(params[n - 1]);

        if (nothing_with_unsigned_bounds)
        {
            const UInt64 begin_x = getSignedBound<UInt64>(params[n - 2], "begin_x", *key_type, getName());
            const UInt64 end_x   = getSignedBound<UInt64>(params[n - 1], "end_x", *key_type, getName());

            return std::make_shared<AggregateFunctionSparkbar<UInt64>>(
                nested_function, width, begin_x, end_x, /*key_multiplier=*/1, arguments, params);
        }

        if (which.isNativeUInt() || which.isDate() || which.isDateTime())
        {
            /// Not `safeGet<UInt64>`: it would reinterpret a negative `Int64` bound (`-1` as `2^64 - 1`).
            const UInt64 begin_x = getSignedBound<UInt64>(params[n - 2], "begin_x", *key_type, getName());
            const UInt64 end_x   = getSignedBound<UInt64>(params[n - 1], "end_x", *key_type, getName());

            return std::make_shared<AggregateFunctionSparkbar<UInt64>>(
                nested_function, width, begin_x, end_x, /*key_multiplier=*/1, arguments, params);
        }

        /// A bare `NULL` key with `DateTime64` bounds (`toDateTime64(...)`) is handled as a `DateTime64`
        /// x-axis of scale 0: the bounds arrive as `DecimalField<DateTime64>` and cannot be read as integers.
        if (which.isDateTime64()
            || (which.isNothing()
                && (params[n - 2].getType() == Field::Types::Decimal64 || params[n - 1].getType() == Field::Types::Decimal64)))
        {
            const UInt32 col_scale = which.isDateTime64() ? typeid_cast<const DataTypeDateTime64 &>(*key_type).getScale() : 0;

            const auto & begin_dec = params[n - 2].safeGet<DecimalField<DateTime64>>();
            const auto & end_dec   = params[n - 1].safeGet<DecimalField<DateTime64>>();

            /// The coarsest scale at which the bound is represented exactly: `toDateTime64('2024-01-01', 9)` is
            /// a whole number of seconds, so it does not need nanoseconds, and does not force them on the other bound.
            const auto exact_scale = [](const DecimalField<DateTime64> & dec)
            {
                Int64 ticks = static_cast<Int64>(dec.getValue());
                UInt32 scale = dec.getScale();
                while (scale > 0 && ticks % 10 == 0)
                {
                    ticks /= 10;
                    --scale;
                }
                return scale;
            };

            /// Bucket entirely at the finest scale among the column and the exact scales of the two bounds.
            /// Working at the common-finest scale means `begin_x`, `end_x`, and the rescaled keys are
            /// always in the same unit and obtained exactly (by multiplication, or by division of a bound
            /// without a remainder). A range that is valid at fine scale therefore can never collapse to
            /// `begin_x >= end_x` after conversion to a coarser column scale, and sub-tick or
            /// single-tick ranges are bucketed correctly instead of throwing.
            const UInt32 result_scale = std::max({col_scale, exact_scale(begin_dec), exact_scale(end_dec)});

            const auto rescale = [result_scale](const DecimalField<DateTime64> & dec) -> Int64
            {
                const Int64 ticks = static_cast<Int64>(dec.getValue());
                const UInt32 scale = dec.getScale();
                if (scale == result_scale)
                    return ticks;
                if (scale > result_scale)
                    return ticks / static_cast<Int64>(DecimalUtils::scaleMultiplier<Int64>(scale - result_scale));
                const Int64 multiplier = static_cast<Int64>(DecimalUtils::scaleMultiplier<Int64>(result_scale - scale));
                Int64 result = 0;
                if (common::mulOverflow(ticks, multiplier, result))
                    throw Exception(ErrorCodes::DECIMAL_OVERFLOW,
                        "DateTime64 value overflows Int64 when rescaling to scale {} "
                        "for aggregate function with Sparkbar suffix",
                        result_scale);
                return result;
            };

            /// Keys are read from the column at `col_scale`; multiply each up to `result_scale`
            /// in add(). `result_scale >= col_scale` always holds, so the multiplier is >= 1.
            const Int64 key_multiplier = static_cast<Int64>(DecimalUtils::scaleMultiplier<Int64>(result_scale - col_scale));

            return std::make_shared<AggregateFunctionSparkbar<Int64>>(
                nested_function, width, rescale(begin_dec), rescale(end_dec), key_multiplier, arguments, params);
        }

        if (which.isDate32())
        {
            const Int32 begin_x = getSignedBound<Int32>(params[n - 2], "begin_x", *key_type, getName());
            const Int32 end_x   = getSignedBound<Int32>(params[n - 1], "end_x", *key_type, getName());

            return std::make_shared<AggregateFunctionSparkbar<Int32>>(
                nested_function, width, begin_x, end_x, /*key_multiplier=*/1, arguments, params);
        }

        /// `Interval` is deliberately not accepted: `DataTypeInterval` keeps the unit in the type
        /// (`IntervalDay`, `IntervalHour`, ...), while `begin_x` and `end_x` arrive here as plain
        /// numeric parameters with the unit already lost. Bucketing raw tick counts of possibly
        /// different units against each other would silently produce wrong results, so an interval
        /// x-axis must be converted to a number explicitly by the query.
        if (which.isNativeInt() || which.isEnum() || which.isNothing())
        {
            const Int64 begin_x = getSignedBound<Int64>(params[n - 2], "begin_x", *key_type, getName());
            const Int64 end_x   = getSignedBound<Int64>(params[n - 1], "end_x", *key_type, getName());

            return std::make_shared<AggregateFunctionSparkbar<Int64>>(
                nested_function, width, begin_x, end_x, /*key_multiplier=*/1, arguments, params);
        }

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of the first argument for aggregate function with {} suffix. "
            "The type must be a native integer, Date, Date32, DateTime, DateTime64, or Enum",
            arguments[0]->getName(), getName());
    }
};

}

void registerAggregateFunctionCombinatorSparkbar(AggregateFunctionCombinatorFactory & factory);
void registerAggregateFunctionCombinatorSparkbar(AggregateFunctionCombinatorFactory & factory)
{
    factory.registerCombinator(std::make_shared<AggregateFunctionCombinatorSparkbar>(), Documentation{
        .description = "Applied as a suffix to a numeric-result aggregate function name (e.g. `sumSparkbar`, `countSparkbar`, `uniqSparkbar`), it applies the nested aggregate function independently to each of `width` buckets spanning the x-axis range `[begin_x, end_x]` and renders the per-bucket results as a Unicode sparkbar string. The first argument is the x-axis (bucket key) column; the remaining arguments are forwarded to the nested aggregate function. The explicit range is required because bucketing happens at aggregation time.",
        .syntax = "<aggregate_function>Sparkbar([<aggregate_function_parameters>,] width, begin_x, end_x)(x_axis, <aggregate_function_arguments>)",
        .related = {}});
}

}
