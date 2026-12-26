#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionResample.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

class AggregateFunctionCombinatorResample final : public IAggregateFunctionCombinator
{
public:
    [[nodiscard]] String getName() const override
    {
        return "Resample";
    }

    [[nodiscard]] DataTypes transformArguments(const DataTypes & arguments) const override
    {
        if (arguments.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Incorrect number of arguments for aggregate function with {} suffix", getName());

        return DataTypes(arguments.begin(), arguments.end() - 1);
    }

    [[nodiscard]] VectorWithMemoryTracking<size_t> getVariantArgumentsToConvert(const DataTypes & arguments) const override
    {
        if (!arguments.empty() && isVariant(arguments.back()))
            return {arguments.size() - 1};
        return {};
    }

    [[nodiscard]] VariantArgumentsOfNestedFunction getVariantArgumentsOfNestedFunction() const override { return VariantArgumentsOfNestedFunction::ConvertedAround; }

    [[nodiscard]] Array transformParameters(const Array & params) const override
    {
        if (params.size() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Incorrect number of parameters for aggregate function with {} suffix", getName());

        return Array(params.begin(), params.end() - 3);
    }

    [[nodiscard]] AggregateFunctionPtr transformAggregateFunction(
        const AggregateFunctionPtr & nested_function,
        const AggregateFunctionProperties &,
        const DataTypes & arguments,
        const Array & params) const override
    {
        WhichDataType which{arguments.back()};

        if (params.size() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Incorrect number of parameters for aggregate function with {} suffix", getName());

        /// A bare `NULL` key arrives here as `Nullable(Nothing)`. It is accepted only if the nested function keeps its result
        /// type for bare `NULL` arguments (`-Sparkbar`): the `Null` adapter skips every row, so every interval has
        /// the result of an empty state, as for a typed `Nullable` `NULL` key. For other nested functions
        /// the `Null` combinator replaces the whole function, so the key type is still rejected.
        const bool nothing_key = arguments.back()->onlyNull() && !nested_function->getArgumentsThatCanBeOnlyNullThroughCombinators().empty();
        /// A bare `NULL` key takes the unsigned path when both bounds are non-negative integers, whatever the kind
        /// of the fields (`UInt64` for literals, `Int64` for `toInt64(0)`): otherwise a valid `UInt64` upper bound
        /// above the `Int64` range would be narrowed to a negative value.
        const auto is_non_negative_integer = [](const Field & field)
        {
            return field.getType() == Field::Types::UInt64
                || (field.getType() == Field::Types::Int64 && field.safeGet<Int64>() >= 0);
        };
        const bool unsigned_params = is_non_negative_integer(params[params.size() - 3])
            && is_non_negative_integer(params[params.size() - 2]);

        if ((nothing_key && unsigned_params) || which.isNativeUInt() || which.isDate() || which.isDateTime() || which.isDateTime64())
        {
            UInt64 begin = params[params.size() - 3].safeGet<UInt64>();
            UInt64 end = params[params.size() - 2].safeGet<UInt64>();

            UInt64 step = params[params.size() - 1].safeGet<UInt64>();

            return std::make_shared<AggregateFunctionResample<UInt64>>(
                nested_function,
                begin,
                end,
                step,
                arguments,
                params);
        }

        if (nothing_key || which.isNativeInt() || which.isEnum() || which.isInterval())
        {
            Int64 begin = 0;
            Int64 end = 0;

            // notice: UInt64 -> Int64 may lead to overflow
            if (!params[params.size() - 3].tryGet<Int64>(begin))
                begin = params[params.size() - 3].safeGet<UInt64>();
            if (!params[params.size() - 2].tryGet<Int64>(end))
                end = params[params.size() - 2].safeGet<UInt64>();

            UInt64 step = params[params.size() - 1].safeGet<UInt64>();

            return std::make_shared<AggregateFunctionResample<Int64>>(
                nested_function,
                begin,
                end,
                step,
                arguments,
                params);
        }

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Illegal types of argument for aggregate function {}, the type "
                        "of the last argument should be native integer or integer-like", getName());
    }
};

}

void registerAggregateFunctionCombinatorResample(AggregateFunctionCombinatorFactory & factory);
void registerAggregateFunctionCombinatorResample(AggregateFunctionCombinatorFactory & factory)
{
    factory.registerCombinator(std::make_shared<AggregateFunctionCombinatorResample>(), Documentation{
        .description = "Applied as a suffix to an aggregate function name (e.g. `sumResample`), it partitions the data into intervals `[start, end)` of width `step` according to a resampling key column and aggregates each interval separately, returning an array of results. `start` must be less than `end`: a range that spans no interval throws an exception. The interval bounds and step are passed in the first parameter list; the nested aggregate function arguments and the resampling key are passed in the second.",
        .syntax = "<aggregate_function>Resample(start, end, step)(<aggregate_function_arguments>, resampling_key)",
        .related = {}});
}

}
