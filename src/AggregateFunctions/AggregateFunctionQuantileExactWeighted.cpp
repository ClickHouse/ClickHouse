#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionQuantile.h>
#include <AggregateFunctions/Helpers.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <Common/HashTable/HashMap.h>
#include <Common/NaNUtils.h>

#include <limits>
#include <numeric>
#include <base/arithmeticOverflow.h>


namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NOT_IMPLEMENTED;
    extern const int ARGUMENT_OUT_OF_BOUND;
}

namespace
{

/** Calculates quantile by counting number of occurrences for each value in a hash map.
  *
  * It uses O(distinct(N)) memory. Can be naturally applied for values with weight.
  * In case of many identical values, it can be more efficient than QuantileExact even when weight is not used.
  */
template <typename Value, bool interpolated>
struct QuantileExactWeighted
{
    struct Int128Hash
    {
        size_t operator()(Int128 x) const
        {
            return CityHash_v1_0_2::Hash128to64({static_cast<UInt64>(x >> 64), static_cast<UInt64>(x & 0xffffffffffffffffll)});
        }
    };

    using Weight = UInt64;
    using UnderlyingType = NativeType<Value>;
    using Hasher = HashCRC32<UnderlyingType>;

    /// When creating, the hash table must be small.
    using Map = HashMapWithStackMemory<UnderlyingType, Weight, Hasher, 4>;
    using Pair = typename Map::value_type;

    Map map;

    void add(const Value & x)
    {
        /// We must skip NaNs as they are not compatible with comparison sorting.
        if (!isNaN(x))
            ++map[x];
    }

    /// The weight is the number of occurrences of a value, so a sum that does not fit `Weight` cannot be represented.
    static Weight addWeights(Weight lhs, Weight rhs)
    {
        Weight sum = 0;
        if (common::addOverflow(lhs, rhs, sum))
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The sum of weights in an exact weighted quantile does not fit UInt64");
        return sum;
    }

    void add(const Value & x, Weight weight)
    {
        if constexpr (!interpolated)
        {
            /// Keep compatibility for function quantilesExactWeighted.
            if (!isNaN(x))
            {
                auto & value_weight = map[x];
                value_weight = addWeights(value_weight, weight);
            }
        }
        else
        {
            /// Ignore values with zero weight in function quantilesExactWeightedInterpolated.
            if (!isNaN(x) && weight)
            {
                auto & value_weight = map[x];
                value_weight = addWeights(value_weight, weight);
            }
        }
    }

    void merge(const QuantileExactWeighted & rhs)
    {
        for (const auto & pair : rhs.map)
        {
            auto & value_weight = map[pair.getKey()];
            value_weight = addWeights(value_weight, pair.getMapped());
        }
    }

    void serialize(WriteBuffer & buf) const
    {
        map.write(buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        typename Map::Reader reader(buf);
        while (reader.next())
        {
            const auto & pair = reader.get();
            /// `add` ignores values with zero weight in `quantilesExactWeightedInterpolated`, so a state that
            /// holds them was not produced by it; skip them so that a state of only zero weights is empty.
            if constexpr (interpolated)
                if (!pair.second)
                    continue;
            map[pair.first] = pair.second;
        }
    }

    /// Get the value of the `level` quantile. The level must be between 0 and 1.
    [[nodiscard]] Value get(Float64 level) const
    {
        if constexpr (interpolated)
            return getInterpolatedImpl(level);
        else
            return getImpl(level);
    }

    /// Get the `size` values of `levels` quantiles. Write `size` results starting with `result` address.
    /// indices - an array of index levels such that the corresponding elements will go in ascending order.
    void getMany(const Float64 * levels, const size_t * indices, size_t num_levels, Value * result) const
    {
        if constexpr (interpolated)
            getManyInterpolatedImpl(levels, indices, num_levels, result);
        else
            getManyImpl(levels, indices, num_levels, result);
    }

    [[nodiscard]] Float64 getFloat(Float64 level) const
    {
        if constexpr (interpolated)
            return getFloatInterpolatedImpl(level);
        else
            return getFloatImpl(level);
    }

    void getManyFloat(const Float64 * levels, const size_t * indices, size_t num_levels, Float64 * result) const
    {
        if constexpr (interpolated)
            getManyFloatInterpolatedImpl(levels, indices, num_levels, result);
        else
            getManyFloatImpl(levels, indices, num_levels, result);
    }

private:
    /// get implementation without interpolation
    [[nodiscard]] Value getImpl(Float64 level) const
    requires(!interpolated)
    {
        size_t size = map.size();

        if (0 == size)
            return std::numeric_limits<Value>::quiet_NaN();

        /// Copy the data to a temporary array to get the element you need in order.
        std::unique_ptr<Pair[]> array_holder(new Pair[size]);
        Pair * array = array_holder.get();

        /// Note: 64-bit integer weight can overflow.
        /// We do some implementation specific behaviour (return approximate or garbage results).
        /// Float64 is used as accumulator here to get approximate results.
        /// But weight can be already overflowed in computations in 'add' and 'merge' methods.
        /// It will be reasonable to change the type of weight to Float64 in the map,
        /// but we don't do that for compatibility of serialized data.

        size_t i = 0;
        Float64 sum_weight = 0;
        for (const auto & pair : map)
        {
            sum_weight += static_cast<Float64>(pair.getMapped());
            array[i] = pair.getValue();
            ++i;
        }

        ::sort(array, array + size, [](const Pair & a, const Pair & b) { return a.first < b.first; });

        Float64 threshold = std::ceil(sum_weight * level);
        Float64 accumulated = 0;

        const Pair * it = array;
        const Pair * end = array + size;
        while (it < end)
        {
            accumulated += static_cast<Float64>(it->second);

            if (accumulated >= threshold)
                break;

            ++it;
        }

        if (it == end)
            --it;

        return it->first;
    }

    /// getMany implementation without interpolation
    void getManyImpl(const Float64 * levels, const size_t * indices, size_t num_levels, Value * result) const
    requires(!interpolated)
    {
        size_t size = map.size();

        if (0 == size)
        {
            for (size_t i = 0; i < num_levels; ++i)
                result[i] = Value();
            return;
        }

        /// Copy the data to a temporary array to get the element you need in order.
        std::unique_ptr<Pair[]> array_holder(new Pair[size]);
        Pair * array = array_holder.get();

        size_t i = 0;
        Float64 sum_weight = 0;
        for (const auto & pair : map)
        {
            sum_weight += static_cast<Float64>(pair.getMapped());
            array[i] = pair.getValue();
            ++i;
        }

        ::sort(array, array + size, [](const Pair & a, const Pair & b) { return a.first < b.first; });

        Float64 accumulated = 0;

        const Pair * it = array;
        const Pair * end = array + size;

        size_t level_index = 0;
        Float64 threshold = std::ceil(sum_weight * levels[indices[level_index]]);

        while (it < end)
        {
            accumulated += static_cast<Float64>(it->second);

            while (accumulated >= threshold)
            {
                result[indices[level_index]] = it->first;
                ++level_index;

                if (level_index == num_levels)
                    return;

                threshold = std::ceil(sum_weight * levels[indices[level_index]]);
            }

            ++it;
        }

        while (level_index < num_levels)
        {
            result[indices[level_index]] = array[size - 1].first;
            ++level_index;
        }
    }

    /// getFloat implementation without interpolation
    [[nodiscard]] Float64 getFloatImpl(Float64) const
    requires(!interpolated)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getFloat is not implemented for QuantileExact");
    }

    /// getManyFloat implementation without interpolation
    void getManyFloatImpl(const Float64 *, const size_t *, size_t, Float64 *) const
    requires(!interpolated)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getManyFloat is not implemented for QuantileExact");
    }

    /// get implementation with interpolation
    [[nodiscard]] Value getInterpolatedImpl(Float64 level) const
    requires interpolated
    {
        size_t size = map.size();
        if (0 == size)
            return Value();

        if constexpr (is_decimal<Value>)
            return Value(getNativeInterpolatedImpl(level));
        else
            return static_cast<Value>(getFloatInterpolatedImpl(level));
    }

    /// getMany implementation with interpolation
    void getManyInterpolatedImpl(const Float64 * levels, const size_t * indices, size_t num_levels, Value * result) const
    requires interpolated
    {
        size_t size = map.size();
        if (0 == size)
        {
            for (size_t i = 0; i < num_levels; ++i)
                result[i] = Value();
            return;
        }

        if constexpr (is_decimal<Value>)
        {
            using Native = typename Value::NativeType;
            std::unique_ptr<Native []> res_holder(new Native[num_levels]);
            Native * res = res_holder.get();
            getManyNativeInterpolatedImpl(levels, indices, num_levels, res);
            for (size_t i = 0; i < num_levels; ++i)
                result[i] = Value(res[i]);
        }
        else
        {
            std::unique_ptr<Float64 []> res_holder(new Float64[num_levels]);
            Float64 * res = res_holder.get();
            getManyFloatInterpolatedImpl(levels, indices, num_levels, res);
            for (size_t i = 0; i < num_levels; ++i)
                result[i] = Value(res[i]);
        }
    }

    /// Sorts the values into `array` and turns the weights into a cumulative sum, so that a
    /// position in `[0, max_position]` selects a value. Returns `max_position`.
    Weight buildCumulativeWeights(Pair * array, size_t size) const
    requires interpolated
    {
        size_t i = 0;
        for (const auto & pair : map)
        {
            array[i] = pair.getValue();
            ++i;
        }

        ::sort(array, array + size, [](const Pair & a, const Pair & b) { return a.first < b.first; });
        std::partial_sum(array, array + size, array,
            [](const Pair & acc, const Pair & p) { return Pair(p.first, addWeights(acc.second, p.second)); });
        /// `add` and `deserialize` keep only positive weights, so the total weight is at least 1.
        return array[size - 1].second - 1;
    }

    /// getFloat implementation with interpolation
    [[nodiscard]] Float64 getFloatInterpolatedImpl(Float64 level) const
    requires interpolated
    {
        size_t size = map.size();

        if (0 == size)
            return std::numeric_limits<Float64>::quiet_NaN();

        /// Copy the data to a temporary array to get the element you need in order.
        std::unique_ptr<Pair[]> array_holder(new Pair[size]);
        Pair * array = array_holder.get();

        Weight max_position = buildCumulativeWeights(array, size);
        Float64 position = static_cast<Float64>(max_position) * level;
        return quantileInterpolated(array, size, position);
    }

    /// getManyFloat implementation with interpolation
    void getManyFloatInterpolatedImpl(const Float64 * levels, const size_t * indices, size_t num_levels, Float64 * result) const
    requires interpolated
    {
        size_t size = map.size();
        if (0 == size)
        {
            for (size_t i = 0; i < num_levels; ++i)
                result[i] = std::numeric_limits<Float64>::quiet_NaN();
            return;
        }

        /// Copy the data to a temporary array to get the element you need in order.
        std::unique_ptr<Pair[]> array_holder(new Pair[size]);
        Pair * array = array_holder.get();

        Weight max_position = buildCumulativeWeights(array, size);

        for (size_t j = 0; j < num_levels; ++j)
        {
            Float64 position = static_cast<Float64>(max_position) * levels[indices[j]];
            result[indices[j]] = quantileInterpolated(array, size, position);
        }
    }

    [[nodiscard]] UnderlyingType getNativeInterpolatedImpl(Float64 level) const
    requires interpolated
    {
        size_t size = map.size();
        std::unique_ptr<Pair[]> array_holder(new Pair[size]);
        Pair * array = array_holder.get();

        Weight max_position = buildCumulativeWeights(array, size);
        Float64 position = static_cast<Float64>(max_position) * level;
        return quantileInterpolatedNative(array, size, position);
    }

    void getManyNativeInterpolatedImpl(const Float64 * levels, const size_t * indices, size_t num_levels, UnderlyingType * result) const
    requires interpolated
    {
        size_t size = map.size();
        std::unique_ptr<Pair[]> array_holder(new Pair[size]);
        Pair * array = array_holder.get();

        Weight max_position = buildCumulativeWeights(array, size);

        for (size_t j = 0; j < num_levels; ++j)
        {
            Float64 position = static_cast<Float64>(max_position) * levels[indices[j]];
            result[indices[j]] = quantileInterpolatedNative(array, size, position);
        }
    }

    /// The two values `position` falls between, and the weight of each.
    struct InterpolationEndpoints
    {
        UnderlyingType lower_key;
        UnderlyingType higher_key;
        Float64 lower_coef;
        Float64 higher_coef;
    };

    /// A rank as `size_t`, saturated: a weight sum near the maximum of `UInt64` rounds up to 2^64 as `Float64`, which a
    /// plain conversion cannot represent.
    static size_t rankFromPosition(Float64 position)
    {
        if (!(position > 0))
            return 0;
        if (position >= static_cast<Float64>(std::numeric_limits<size_t>::max()))
            return std::numeric_limits<size_t>::max();
        return static_cast<size_t>(position);
    }

    [[nodiscard]] InterpolationEndpoints interpolationEndpoints(const Pair * array, size_t size, Float64 position) const
    requires interpolated
    {
        size_t lower = rankFromPosition(std::floor(position));
        size_t higher = rankFromPosition(std::ceil(position));

        /// The first cumulative weight above the rank, as `a.second < rank + 1` without the addition, which wraps for the
        /// maximum rank.
        const auto * lower_it = std::lower_bound(array, array + size, lower, [](const Pair & a, size_t b) { return a.second <= b; });
        const auto * higher_it = std::lower_bound(array, array + size, higher, [](const Pair & a, size_t b) { return a.second <= b; });
        if (lower_it == array + size)
            lower_it = array + size - 1;
        if (higher_it == array + size)
            higher_it = array + size - 1;

        UnderlyingType lower_key = lower_it->first;
        UnderlyingType higher_key = higher_it->first;

        if (lower == higher || lower_key == higher_key)
            return {lower_key, lower_key, 1., 0.};

        return {
            lower_key,
            higher_key,
            static_cast<Float64>(higher) - position,
            position - static_cast<Float64>(lower)};
    }

    /// Calculate quantile, using linear interpolation between two closest values
    Float64 quantileInterpolated(const Pair * array, size_t size, Float64 position) const
    requires interpolated
    {
        const auto endpoints = interpolationEndpoints(array, size, position);
        /// Coincident endpoints are returned without forming a product: `inf * 0.0` is a NaN.
        if (endpoints.lower_key == endpoints.higher_key)
            return static_cast<Float64>(endpoints.lower_key);
        return static_cast<Float64>(endpoints.lower_key) * endpoints.lower_coef
            + static_cast<Float64>(endpoints.higher_key) * endpoints.higher_coef;
    }

    UnderlyingType quantileInterpolatedNative(const Pair * array, size_t size, Float64 position) const
    requires interpolated
    {
        const auto endpoints = interpolationEndpoints(array, size, position);
        return QuantileInterpolation::interpolate<UnderlyingType>(
            endpoints.lower_key,
            endpoints.higher_key,
            endpoints.higher_coef,
            [&] {
                return static_cast<Float64>(endpoints.lower_key) * endpoints.lower_coef
                    + static_cast<Float64>(endpoints.higher_key) * endpoints.higher_coef;
            },
            /* forms_native_difference= */ false);
    }
};


template <typename Value, bool return_float, bool interpolated>
using FuncQuantileExactWeighted = AggregateFunctionQuantile<
    Value,
    QuantileExactWeighted<Value, interpolated>,
    std::conditional_t<interpolated, NameQuantileExactWeightedInterpolated, NameQuantileExactWeighted>,
    UInt64,
    std::conditional_t<return_float, Float64, void>,
    false,
    false>;
template <typename Value, bool return_float, bool interpolated>
using FuncQuantilesExactWeighted = AggregateFunctionQuantile<
    Value,
    QuantileExactWeighted<Value, interpolated>,
    std::conditional_t<interpolated, NameQuantilesExactWeightedInterpolated, NameQuantilesExactWeighted>,
    UInt64,
    std::conditional_t<return_float, Float64, void>,
    true,
    false>;

template <template <typename, bool, bool> class Function, bool interpolated>
AggregateFunctionPtr createAggregateFunctionQuantile(
    const std::string & name, const DataTypes & argument_types, const Array & params, const Settings *)
{
    if (argument_types.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Aggregate function {} requires at least one argument", name);

    const DataTypePtr & argument_type = argument_types[0];
    WhichDataType which(argument_type);

#define DISPATCH(TYPE) \
    if (which.idx == TypeIndex::TYPE) \
        return std::make_shared<Function<TYPE, interpolated, interpolated>>(argument_types, params);
    FOR_BASIC_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
    if (which.idx == TypeIndex::Date) return std::make_shared<Function<DataTypeDate::FieldType, false, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::DateTime) return std::make_shared<Function<DataTypeDateTime::FieldType, false, interpolated>>(argument_types, params);

    if (which.idx == TypeIndex::Decimal32) return std::make_shared<Function<Decimal32, false, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::Decimal64) return std::make_shared<Function<Decimal64, false, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::Decimal128) return std::make_shared<Function<Decimal128, false, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::Decimal256) return std::make_shared<Function<Decimal256, false, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::Decimal512) return std::make_shared<Function<Decimal512, false, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::DateTime64) return std::make_shared<Function<DateTime64, false, interpolated>>(argument_types, params);

    if (which.idx == TypeIndex::Int128) return std::make_shared<Function<Int128, interpolated, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::UInt128) return std::make_shared<Function<UInt128, interpolated, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::Int256) return std::make_shared<Function<Int256, interpolated, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::UInt256) return std::make_shared<Function<UInt256, interpolated, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::Int512) return std::make_shared<Function<Int512, interpolated, interpolated>>(argument_types, params);
    if (which.idx == TypeIndex::UInt512) return std::make_shared<Function<UInt512, interpolated, interpolated>>(argument_types, params);

    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument for aggregate function {}",
                    argument_type->getName(), name);
}

}

void registerAggregateFunctionsQuantileExactWeighted(AggregateFunctionFactory & factory);
void registerAggregateFunctionsQuantileExactWeighted(AggregateFunctionFactory & factory)
{
    /// For aggregate functions returning array we cannot return NULL on empty set.
    AggregateFunctionProperties properties = { .returns_default_when_only_null = true, .variant_arguments_conversion = VariantArgumentsConversion::All};

    FunctionDocumentation::Description description = R"(
Exactly computes the [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence, taking into account the weight of each element.

To get the exact value, all the passed values are combined into an array, which is then partially sorted.
Each value is counted with its weight, as if it is present `weight` times.
A hash table is used in the algorithm.
Because of this, if the passed values are frequently repeated, the function consumes less RAM than [`quantileExact`](/reference/functions/aggregate-functions/quantileExact#quantileExact).
You can use this function instead of `quantileExact` and specify the weight 1.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [quantiles](/reference/functions/aggregate-functions/quantiles#quantiles) function.
    )";
    FunctionDocumentation::Syntax syntax = R"(
quantileExactWeighted(level)(expr, weight)
    )";
    FunctionDocumentation::Arguments arguments = {
        {"expr", "Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`.", {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}},
        {"weight", "Column with weights of sequence members. Weight is a number of value occurrences.", {"UInt*"}}
    };
    FunctionDocumentation::Parameters parameters = {
        {"level", "Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median.", {"Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Quantile of the specified level. For numeric data types the output format matches the input format.", {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Computing exact weighted quantile",
        R"(
CREATE TABLE t (
    n Int32,
    val UInt32
) ENGINE = Memory;

-- Insert the sample data
INSERT INTO t VALUES
(0, 3),
(1, 2),
(2, 1),
(5, 4);

SELECT quantileExactWeighted(n, val) FROM t;
        )",
        R"(
┌─quantileExactWeighted(n, val)─┐
│                             1 │
└───────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction(NameQuantileExactWeighted::name, {createAggregateFunctionQuantile<FuncQuantileExactWeighted, false>, documentation, {.variant_arguments_conversion = VariantArgumentsConversion::All}});

    FunctionDocumentation::Description description_quantiles = R"(
Exactly computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously, taking into account the weight of each element.

This function is equivalent to [`quantileExactWeighted`](/reference/functions/aggregate-functions/quantileExactWeighted) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.
    )";
    FunctionDocumentation::Syntax syntax_quantiles = R"(
quantilesExactWeighted(level1, level2, ...)(expr, weight)
    )";
    FunctionDocumentation::Arguments arguments_quantiles = {
        {"expr", "Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`.", {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}},
        {"weight", "Column with weights of sequence members. Weight is a number of value occurrences.", {"UInt*"}}
    };
    FunctionDocumentation::Parameters parameters_quantiles = {
        {"level", "Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`.", {"Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_quantiles = {"Array of quantiles of the specified levels in the same order as the levels were specified. For numeric data types the output format matches the input format.", {"Array((U)Int*)", "Array(Int128)", "Array(UInt128)", "Array(Int256)", "Array(UInt256)", "Array(Float*)", "Array(Decimal*)", "Array(Date)", "Array(DateTime)", "Array(DateTime64)"}};
    FunctionDocumentation::Examples examples_quantiles = {
    {
        "Computing multiple exact weighted quantiles",
        R"(
SELECT quantilesExactWeighted(0.25, 0.5, 0.75)(number, 1) FROM numbers(10)
        )",
        R"(
┌─quantilesExactWeighted(0.25, 0.5, 0.75)(number, 1)─┐
│ [2,4,7]                                            │
└────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_quantiles = {1, 1};
    FunctionDocumentation::Category category_quantiles = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_quantiles = {description_quantiles, syntax_quantiles, arguments_quantiles, parameters_quantiles, returned_value_quantiles, examples_quantiles, introduced_in_quantiles, category_quantiles};

    factory.registerFunction(NameQuantilesExactWeighted::name, {createAggregateFunctionQuantile<FuncQuantilesExactWeighted, false>, documentation_quantiles, properties});

    FunctionDocumentation::Description description_interpolated = R"(
Computes [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence using linear interpolation, taking into account the weight of each element.

To get the interpolated value, all the passed values are combined into an array, which are then sorted by their corresponding weights.
Quantile interpolation is then performed using the [weighted percentile method](https://en.wikipedia.org/wiki/Percentile#The_weighted_percentile_method) by building a cumulative distribution based on weights and then a linear interpolation is performed using the weights and the values to compute the quantiles.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [quantiles](/reference/functions/aggregate-functions/quantiles#quantiles) function.

We strongly recommend using `quantileExactWeightedInterpolated` instead of `quantileInterpolatedWeighted` because `quantileExactWeightedInterpolated` is more accurate than `quantileInterpolatedWeighted`.
See the example below for more details.
    )";
    FunctionDocumentation::Syntax syntax_interpolated = R"(
quantileExactWeightedInterpolated(level)(expr, weight)
    )";
    FunctionDocumentation::Arguments arguments_interpolated = {
        {"expr", "Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`.", {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}},
        {"weight", "Column with weights of sequence members. Weight is a number of value occurrences.", {"UInt*"}}
    };
    FunctionDocumentation::Parameters parameters_interpolated = {
        {"level", "Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median.", {"Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_interpolated = {"Quantile of the specified level. Numeric arguments produce `Float64`, while `Decimal`, `Date`, `DateTime` and `DateTime64` arguments keep their input format.", {"Float64", "Decimal*", "Date", "DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples_interpolated = {
    {
        "Computing exact weighted interpolated quantile",
        R"(
CREATE TABLE t (
    n Int32,
    val UInt32
) ENGINE = Memory;

INSERT INTO t VALUES (0, 3), (1, 2), (2, 1), (5, 4);

SELECT quantileExactWeightedInterpolated(n, val) FROM t;
        )",
        R"(
┌─quantileExactWeightedInterpolated(n, val)─┐
│                                       1.5 │
└───────────────────────────────────────────┘
        )"
    },
    {
        "Prefer quantileExactWeightedInterpolated over quantileInterpolatedWeighted",
        R"(
SELECT
    quantileExactWeightedInterpolated(0.99)(number, 1),
    quantile(0.99)(number),
    quantileInterpolatedWeighted(0.99)(number, 1)
FROM numbers(9)
        )",
        R"(
┌─quantileExactWeightedInterpolated(0.99)(number, 1)─┬─quantile(0.99)(number)─┬─quantileInterpolatedWeighted(0.99)(number, 1)─┐
│                                               7.92 │                   7.92 │                                             8 │
└────────────────────────────────────────────────────┴────────────────────────┴───────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_interpolated = {24, 10};
    FunctionDocumentation::Category category_interpolated = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_interpolated = {description_interpolated, syntax_interpolated, arguments_interpolated, parameters_interpolated, returned_value_interpolated, examples_interpolated, introduced_in_interpolated, category_interpolated};

    factory.registerFunction(NameQuantileExactWeightedInterpolated::name, {createAggregateFunctionQuantile<FuncQuantileExactWeighted, true>, documentation_interpolated, {.variant_arguments_conversion = VariantArgumentsConversion::All}});
    FunctionDocumentation::Description description_quantiles_interpolated = R"(
Computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence using linear interpolation at different levels simultaneously, taking into account the weight of each element.

This function is equivalent to [`quantileExactWeightedInterpolated`](/reference/functions/aggregate-functions/quantileExactWeightedInterpolated) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.
    )";
    FunctionDocumentation::Syntax syntax_quantiles_interpolated = R"(
quantilesExactWeightedInterpolated(level1, level2, ...)(expr, weight)
    )";
    FunctionDocumentation::Arguments arguments_quantiles_interpolated = {
        {"expr", "Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`.", {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}},
        {"weight", "Column with weights of sequence members. Weight is a number of value occurrences.", {"UInt*"}}
    };
    FunctionDocumentation::Parameters parameters_quantiles_interpolated = {
        {"level", "Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`.", {"Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_quantiles_interpolated = {"Array of quantiles of the specified levels in the same order as the levels were specified. Numeric arguments produce `Float64`, while `Decimal`, `Date`, `DateTime` and `DateTime64` arguments keep their input format.", {"Array(Float64)", "Array(Decimal*)", "Array(Date)", "Array(DateTime)", "Array(DateTime64)"}};
    FunctionDocumentation::Examples examples_quantiles_interpolated = {
    {
        "Computing multiple exact weighted interpolated quantiles",
        R"(
SELECT quantilesExactWeightedInterpolated(0.25, 0.5, 0.75)(number, 1) FROM numbers(10)
        )",
        R"(
┌─quantilesExactWeightedInterpolated(0.25, 0.5, 0.75)(number, 1)─┐
│ [2.25,4.5,6.75]                                                │
└────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_quantiles_interpolated = {24, 10};
    FunctionDocumentation::Category category_quantiles_interpolated = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_quantiles_interpolated = {description_quantiles_interpolated, syntax_quantiles_interpolated, arguments_quantiles_interpolated, parameters_quantiles_interpolated, returned_value_quantiles_interpolated, examples_quantiles_interpolated, introduced_in_quantiles_interpolated, category_quantiles_interpolated};

    factory.registerFunction(
        NameQuantilesExactWeightedInterpolated::name, {createAggregateFunctionQuantile<FuncQuantilesExactWeighted, true>, documentation_quantiles_interpolated, properties});

    /// 'median' is an alias for 'quantile'
    factory.registerAlias("medianExactWeighted", NameQuantileExactWeighted::name);
    factory.registerAlias("medianExactWeightedInterpolated", NameQuantileExactWeightedInterpolated::name);
}

}
