#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Core/DecimalFunctions.h>
#include <Common/FieldVisitorWriteBinary.h>
#include <Common/levenshteinDistance.h>
#include <Common/levenshteinDistanceWeighted.h>
#include <Common/PODArray.h>
#include <Common/iota.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/CancellationBudget.h>

#include <numeric>
#include <tuple>
#include <span>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
}

namespace
{

using ArrayColumns = VectorWithMemoryTracking<const ColumnArray *>;

template <typename... Types>
struct TypesOf
{
    /// Calls `func` with a null pointer to every type in turn, until it returns true.
    template <typename Func>
    static bool any(Func && func)
    {
        return (func(static_cast<const Types *>(nullptr)) || ...);
    }
};

/// Arrays of these types are compared as they are stored. Arrays of other types, except strings, are compared as `Field`.
using NumericElementTypes = TypesOf<
    UInt8, UInt16, UInt32, UInt64, UInt128, UInt256,
    Int8, Int16, Int32, Int64, Int128, Int256,
    Float32, Float64,
    Decimal32, Decimal64, Decimal128, Decimal256, Decimal512, DateTime64>;

/// Every type that `getReturnTypeImpl` accepts for the weights.
using WeightTypes = TypesOf<
    UInt8, UInt16, UInt32, UInt64, UInt128, UInt256,
    Int8, Int16, Int32, Int64, Int128, Int256,
    BFloat16, Float32, Float64>;

/// Returns the sum of the sizes of the strings.
template <typename Column>
size_t extractStrings(const Column & data, size_t offset, size_t count, VectorWithMemoryTracking<std::string_view> & res)
{
    res.clear();
    res.reserve(count);
    size_t bytes = 0;
    for (size_t j = 0; j < count; ++j)
        bytes += res.emplace_back(data.getDataAt(offset + j)).size();
    return bytes;
}

size_t sumOfFieldSizes(const Array & elements)
{
    size_t bytes = 0;
    for (const auto & element : elements)
        bytes += getFieldBinarySize(element);
    return bytes;
}

/// The cost of comparing an element of one array with an element of the other, in the units of `CancellationBudget`.
/// A comparison reads at most the shorter of the two elements, so the smaller average is enough for the whole matrix.
size_t unitsPerComparison(size_t from_bytes, size_t from_size, size_t to_bytes, size_t to_size)
{
    /// Also when an array is empty. Most arrays have short elements and need no division.
    if (from_bytes <= from_size * CancellationBudget::bytes_per_unit || to_bytes <= to_size * CancellationBudget::bytes_per_unit)
        return 1;
    return 1 + std::min(from_bytes / from_size, to_bytes / to_size) / CancellationBudget::bytes_per_unit;
}

/// Decimals with different scales are equal when they have the same value. The element with the higher scale is
/// divided by 10^(scale difference): they are equal only if there is no remainder and the quotient is the other
/// element. It is done once per element, and it cannot overflow, unlike scaling the other element up.
/// An element with a remainder is not equal to anything.
template <typename N>
struct ScaleAlignedElement
{
    typename N::NativeType value;
    bool exact;

    bool operator==(const ScaleAlignedElement & other) const { return exact && other.exact && value == other.value; }
};

template <typename N>
void alignScale(const N * data, size_t size, typename N::NativeType divisor, VectorWithMemoryTracking<ScaleAlignedElement<N>> & res)
{
    res.clear();
    res.reserve(size);
    for (size_t i = 0; i < size; ++i)
    {
        const auto value = data[i].value;
        res.push_back({static_cast<typename N::NativeType>(value / divisor), value % divisor == 0});
    }
}

/// The divisors of the two sides: 1 for the side with the lower scale.
template <typename N>
std::pair<typename N::NativeType, typename N::NativeType> scaleDivisors(UInt32 from_scale, UInt32 to_scale)
{
    using T = typename N::NativeType;
    if (from_scale > to_scale)
        return {DecimalUtils::scaleMultiplier<T>(from_scale - to_scale), T(1)};
    return {T(1), DecimalUtils::scaleMultiplier<T>(to_scale - from_scale)};
}


/// `arrayLevenshteinDistance`: the distance without weights.

template <typename N>
bool tryLevenshteinNumber(
    const ColumnArray & from_array, const ColumnArray & to_array, ColumnUInt32::Container & res_values, CancellationBudget & budget)
{
    const ColumnVectorOrDecimal<N> * column_from = checkAndGetColumn<ColumnVectorOrDecimal<N>>(&from_array.getData());
    const ColumnVectorOrDecimal<N> * column_to = checkAndGetColumn<ColumnVectorOrDecimal<N>>(&to_array.getData());
    if (!column_from || !column_to)
        return false;

    if constexpr (is_decimal<N>)
    {
        if (column_from->getScale() != column_to->getScale())
        {
            const auto [from_divisor, to_divisor] = scaleDivisors<N>(column_from->getScale(), column_to->getScale());
            VectorWithMemoryTracking<ScaleAlignedElement<N>> from;
            VectorWithMemoryTracking<ScaleAlignedElement<N>> to;
            for (size_t row = 0; row < from_array.size(); row++)
            {
                const size_t from_size = from_array.getSize(row);
                const size_t to_size = to_array.getSize(row);
                if (from_size == 0 || to_size == 0)
                {
                    res_values[row] = static_cast<UInt32>(from_size + to_size);
                    continue;
                }
                alignScale<N>(column_from->getData().data() + from_array.getOffset(row), from_size, from_divisor, from);
                alignScale<N>(column_to->getData().data() + to_array.getOffset(row), to_size, to_divisor, to);
                res_values[row] = static_cast<UInt32>(levenshteinDistance<ScaleAlignedElement<N>>(from, to, 1, budget));
            }
            return true;
        }
    }

    ColumnArray::OffsetsView from_offsets = from_array.getOffsets();
    ColumnArray::Offset prev_from_offset = 0;

    ColumnArray::OffsetsView to_offsets = to_array.getOffsets();
    ColumnArray::Offset prev_to_offset = 0;

    for (size_t row = 0; row < from_array.size(); row++)
    {
        std::span<const N> from(column_from->getData().begin() + prev_from_offset, from_offsets[row] - prev_from_offset);
        prev_from_offset = from_offsets[row];
        std::span<const N> to(column_to->getData().begin() + prev_to_offset, to_offsets[row] - prev_to_offset);
        prev_to_offset = to_offsets[row];

        res_values[row] = static_cast<UInt32>(levenshteinDistance<N>(from, to, 1, budget));
    }
    return true;
}

template <typename Column>
bool tryLevenshteinString(
    const ColumnArray & from_array, const ColumnArray & to_array, ColumnUInt32::Container & res_values, CancellationBudget & budget)
{
    const Column * from_data = checkAndGetColumn<Column>(&from_array.getData());
    const Column * to_data = checkAndGetColumn<Column>(&to_array.getData());
    if (!from_data || !to_data)
        return false;

    VectorWithMemoryTracking<std::string_view> from;
    VectorWithMemoryTracking<std::string_view> to;
    for (size_t row = 0; row < from_array.size(); row++)
    {
        const size_t from_bytes = extractStrings(*from_data, from_array.getOffset(row), from_array.getSize(row), from);
        const size_t to_bytes = extractStrings(*to_data, to_array.getOffset(row), to_array.getSize(row), to);
        const size_t units = unitsPerComparison(from_bytes, from.size(), to_bytes, to.size());
        res_values[row] = static_cast<UInt32>(levenshteinDistance<std::string_view>(from, to, units, budget));
    }
    return true;
}

void levenshteinGeneric(
    const ColumnArray & from_array, const ColumnArray & to_array, ColumnUInt32::Container & res_values, CancellationBudget & budget)
{
    for (size_t row = 0; row < from_array.size(); row++)
    {
        // Effective Levenshtein realization from Common/levenshteinDistance
        Array from = from_array[row].safeGet<Array>();
        Array to = to_array[row].safeGet<Array>();
        const size_t units = unitsPerComparison(sumOfFieldSizes(from), from.size(), sumOfFieldSizes(to), to.size());
        res_values[row] = static_cast<UInt32>(levenshteinDistance<Field>(from, to, units, budget));
    }
}

ColumnPtr executeLevenshtein(const ArrayColumns & columns, const String & function_name)
{
    const ColumnArray & from_array = *columns[0];
    const ColumnArray & to_array = *columns[1];

    auto res = ColumnUInt32::create();
    ColumnUInt32::Container & res_values = res->getData();
    res_values.resize(from_array.size());

    const std::function<void()> check_cancellation = makeCancellationCheck(function_name);
    CancellationBudget budget(check_cancellation);

    if (NumericElementTypes::any([&]<typename N>(const N *) { return tryLevenshteinNumber<N>(from_array, to_array, res_values, budget); })
        || tryLevenshteinString<ColumnString>(from_array, to_array, res_values, budget)
        || tryLevenshteinString<ColumnFixedString>(from_array, to_array, res_values, budget))
        return res;

    levenshteinGeneric(from_array, to_array, res_values, budget);
    return res;
}


/// `arrayLevenshteinDistanceWeighted` and `arraySimilarity`: the distance with weights.
///
/// The calculation depends on the type of the elements (how to compare them) and on the type of the weights (how to
/// sum them). The two are separated, so that the code is not compiled for every pair of types: `IElementsOfArrays`
/// gives the elements with the way to compare them, and the weights are converted to one of the three types in which
/// they are summed. See `LevenshteinDistanceWeighted`.

class IElementsOfArrays
{
public:
    virtual ~IElementsOfArrays() = default;

    /// The arrays in the row. The pointers are valid until the next call.
    virtual LevenshteinArrays get(size_t row) = 0;
};

class NumericElementsOfArrays final : public IElementsOfArrays
{
public:
    template <typename N>
    NumericElementsOfArrays(const ColumnArray & from_array_, const ColumnArray & to_array_, const N * from_data_, const N * to_data_)
        : from_array(from_array_)
        , to_array(to_array_)
        , from_data(reinterpret_cast<const char *>(from_data_))
        , to_data(reinterpret_cast<const char *>(to_data_))
        , element_size(sizeof(N))
        , compare(&levenshteinCompareRow<N>)
    {
    }

    LevenshteinArrays get(size_t row) override
    {
        return
        {
            from_data + from_array.getOffset(row) * element_size, from_array.getSize(row),
            to_data + to_array.getOffset(row) * element_size, to_array.getSize(row),
            element_size, compare, nullptr
        };
    }

private:
    const ColumnArray & from_array;
    const ColumnArray & to_array;
    const char * from_data;
    const char * to_data;
    size_t element_size;
    LevenshteinCompareRowFunc compare;
};

template <typename Column>
class StringElementsOfArrays final : public IElementsOfArrays
{
public:
    StringElementsOfArrays(const ColumnArray & from_array_, const ColumnArray & to_array_, const Column & from_data_, const Column & to_data_)
        : from_array(from_array_), to_array(to_array_), from_data(from_data_), to_data(to_data_)
    {
    }

    LevenshteinArrays get(size_t row) override
    {
        const size_t from_bytes = extractStrings(from_data, from_array.getOffset(row), from_array.getSize(row), from);
        const size_t to_bytes = extractStrings(to_data, to_array.getOffset(row), to_array.getSize(row), to);
        LevenshteinArrays arrays = LevenshteinArrays::ofStrings(from, to);
        arrays.units_per_comparison = unitsPerComparison(from_bytes, from.size(), to_bytes, to.size());
        return arrays;
    }

private:
    const ColumnArray & from_array;
    const ColumnArray & to_array;
    const Column & from_data;
    const Column & to_data;
    VectorWithMemoryTracking<std::string_view> from;
    VectorWithMemoryTracking<std::string_view> to;
};

template <typename N>
class ScaleAlignedElementsOfArrays final : public IElementsOfArrays
{
public:
    ScaleAlignedElementsOfArrays(const ColumnArray & from_array_, const ColumnArray & to_array_, const N * from_data_, const N * to_data_, UInt32 from_scale, UInt32 to_scale)
        : from_array(from_array_), to_array(to_array_), from_data(from_data_), to_data(to_data_)
    {
        std::tie(from_divisor, to_divisor) = scaleDivisors<N>(from_scale, to_scale);
    }

    LevenshteinArrays get(size_t row) override
    {
        const size_t from_size = from_array.getSize(row);
        const size_t to_size = to_array.getSize(row);
        /// With an empty array the elements are not compared, so they are not aligned.
        if (from_size == 0 || to_size == 0)
            return LevenshteinArrays::comparedByRows<N>({from_data + from_array.getOffset(row), from_size}, {to_data + to_array.getOffset(row), to_size});
        alignScale<N>(from_data + from_array.getOffset(row), from_size, from_divisor, from);
        alignScale<N>(to_data + to_array.getOffset(row), to_size, to_divisor, to);
        return LevenshteinArrays::comparedByRows<ScaleAlignedElement<N>>(from, to);
    }

private:
    const ColumnArray & from_array;
    const ColumnArray & to_array;
    const N * from_data;
    const N * to_data;
    typename N::NativeType from_divisor;
    typename N::NativeType to_divisor;
    VectorWithMemoryTracking<ScaleAlignedElement<N>> from;
    VectorWithMemoryTracking<ScaleAlignedElement<N>> to;
};

class GenericElementsOfArrays final : public IElementsOfArrays
{
public:
    GenericElementsOfArrays(const ColumnArray & from_array_, const ColumnArray & to_array_)
        : from_array(from_array_), to_array(to_array_)
    {
    }

    LevenshteinArrays get(size_t row) override
    {
        from = from_array[row].safeGet<Array>();
        to = to_array[row].safeGet<Array>();
        LevenshteinArrays arrays = LevenshteinArrays::comparedOneByOne<Field>(from, to);
        arrays.units_per_comparison = unitsPerComparison(sumOfFieldSizes(from), from.size(), sumOfFieldSizes(to), to.size());
        return arrays;
    }

private:
    const ColumnArray & from_array;
    const ColumnArray & to_array;
    Array from;
    Array to;
};

std::unique_ptr<IElementsOfArrays> createElementsOfArrays(const ColumnArray & from_array, const ColumnArray & to_array)
{
    std::unique_ptr<IElementsOfArrays> res;

    auto try_numbers = [&]<typename N>(const N *)
    {
        const ColumnVectorOrDecimal<N> * column_from = checkAndGetColumn<ColumnVectorOrDecimal<N>>(&from_array.getData());
        const ColumnVectorOrDecimal<N> * column_to = checkAndGetColumn<ColumnVectorOrDecimal<N>>(&to_array.getData());
        if (!column_from || !column_to)
            return false;
        if constexpr (is_decimal<N>)
        {
            if (column_from->getScale() != column_to->getScale())
            {
                res = std::make_unique<ScaleAlignedElementsOfArrays<N>>(
                    from_array, to_array, column_from->getData().data(), column_to->getData().data(), column_from->getScale(), column_to->getScale());
                return true;
            }
        }
        res = std::make_unique<NumericElementsOfArrays>(from_array, to_array, column_from->getData().data(), column_to->getData().data());
        return true;
    };

    auto try_strings = [&]<typename Column>(const Column *)
    {
        const Column * from_data = checkAndGetColumn<Column>(&from_array.getData());
        const Column * to_data = checkAndGetColumn<Column>(&to_array.getData());
        if (!from_data || !to_data)
            return false;
        res = std::make_unique<StringElementsOfArrays<Column>>(from_array, to_array, *from_data, *to_data);
        return true;
    };

    if (NumericElementTypes::any(try_numbers) || TypesOf<ColumnString, ColumnFixedString>::any(try_strings))
        return res;

    return std::make_unique<GenericElementsOfArrays>(from_array, to_array);
}

/// Integer weights are summed exactly, whatever their values are, and the sum is converted to Float64 once at the end.
/// Usually the sum of the absolute values of the weights of both arrays fits in Int64. Then no sum of a part of the
/// weights can overflow Int64, so the weights are summed in it. Otherwise they are summed in a wide integer that is
/// enough for any feasible number of weights: overflowing it would need more than 2^64 elements.
/// Floating point weights are summed in Float64.
template <typename Weight>
using WideAccumulator = std::conditional_t<(sizeof(Weight) > 16), wide::integer<512, signed>, Int256>;

/// Converts the weights to Int64 and adds their absolute values to `sum_of_absolute_values`.
/// Returns false if a weight or the sum does not fit in Int64.
template <typename Weight>
bool tryConvertWeightsToInt64(std::span<const Weight> weights, PODArray<Int64> & res, UInt64 & sum_of_absolute_values)
{
    static constexpr Int64 max = std::numeric_limits<Int64>::max();

    res.resize(weights.size());
    for (size_t i = 0; i < weights.size(); ++i)
    {
        const Weight weight = weights[i];
        if constexpr (sizeof(Weight) >= sizeof(Int64))
        {
            /// The lowest value of Int64 does not fit as well: its absolute value is not in Int64.
            if constexpr (is_signed_v<Weight>)
            {
                if (weight < -max || weight > max)
                    return false;
            }
            else
            {
                if (weight > static_cast<UInt64>(max))
                    return false;
            }
        }

        const Int64 value = static_cast<Int64>(weight);
        res[i] = value;

        /// None of the two is greater than the maximum of Int64, so the sum does not overflow.
        sum_of_absolute_values += static_cast<UInt64>(value < 0 ? -value : value);
        if (sum_of_absolute_values > static_cast<UInt64>(max))
            return false;
    }
    return true;
}

template <typename Weight, typename Accumulator>
std::span<const Accumulator> convertWeights(std::span<const Weight> weights, PODArray<Accumulator> & res)
{
    if constexpr (std::is_same_v<Weight, Accumulator>)
    {
        return weights;
    }
    else
    {
        res.resize(weights.size());
        for (size_t i = 0; i < weights.size(); ++i)
            res[i] = static_cast<Accumulator>(weights[i]);
        return {res.data(), res.size()};
    }
}

/// The result for a row: the distance, or the similarity, which is the distance relative to the sum of the weights.
template <typename Accumulator>
Float64 calculateRow(
    LevenshteinDistanceWeighted<Accumulator> & calculator,
    const LevenshteinArrays & arrays,
    std::span<const Accumulator> from_weights,
    std::span<const Accumulator> to_weights,
    bool similarity,
    CancellationBudget & budget)
{
    const Float64 distance = calculator.calculate(arrays, from_weights, to_weights, budget);
    if (!similarity)
        return distance;

    if (distance == 0)
        return 1.0;

    // Sum the weights in the accumulator (exact for integral weights, no overflow/UB), then
    // convert once to Float64 to match the distance domain. Mirrors `LevenshteinDistanceWeighted`.
    Accumulator weights_acc = 0;
    for (const auto & weight : from_weights)
        weights_acc += weight;
    for (const auto & weight : to_weights)
        weights_acc += weight;
    const Float64 weights_sum = static_cast<Float64>(weights_acc);
    if (weights_sum == 0)
        return 1.0;
    return 1.0 - (distance / weights_sum);
}

/// Returns false if the weights have another type.
template <typename Weight>
bool tryExecuteWeighted(
    IElementsOfArrays & elements,
    const ColumnArray & from_weights_array,
    const ColumnArray & to_weights_array,
    bool similarity,
    ColumnFloat64::Container & res_values,
    CancellationBudget & budget)
{
    const ColumnVector<Weight> * column_from_weights = checkAndGetColumn<ColumnVector<Weight>>(&from_weights_array.getData());
    const ColumnVector<Weight> * column_to_weights = checkAndGetColumn<ColumnVector<Weight>>(&to_weights_array.getData());
    if (!column_from_weights || !column_to_weights)
        return false;

    const Weight * from_weights_data = column_from_weights->getData().data();
    const Weight * to_weights_data = column_to_weights->getData().data();

    auto weights_of_row = [&](size_t row) -> std::pair<std::span<const Weight>, std::span<const Weight>>
    {
        return
        {
            {from_weights_data + from_weights_array.getOffset(row), from_weights_array.getSize(row)},
            {to_weights_data + to_weights_array.getOffset(row), to_weights_array.getSize(row)}
        };
    };

    if constexpr (is_integer<Weight>)
    {
        LevenshteinDistanceWeighted<Int64> calculator;
        LevenshteinDistanceWeighted<WideAccumulator<Weight>> wide_calculator;
        PODArray<Int64> from_converted;
        PODArray<Int64> to_converted;
        PODArray<WideAccumulator<Weight>> from_wide;
        PODArray<WideAccumulator<Weight>> to_wide;

        for (size_t row = 0; row < res_values.size(); row++)
        {
            const auto [from_weights, to_weights] = weights_of_row(row);
            const LevenshteinArrays arrays = elements.get(row);

            UInt64 sum_of_absolute_values = 0;
            if (tryConvertWeightsToInt64(from_weights, from_converted, sum_of_absolute_values)
                && tryConvertWeightsToInt64(to_weights, to_converted, sum_of_absolute_values))
            {
                res_values[row] = calculateRow<Int64>(
                    calculator, arrays, {from_converted.data(), from_converted.size()}, {to_converted.data(), to_converted.size()}, similarity, budget);
            }
            else
            {
                res_values[row] = calculateRow<WideAccumulator<Weight>>(
                    wide_calculator, arrays, convertWeights(from_weights, from_wide), convertWeights(to_weights, to_wide), similarity, budget);
            }
        }
    }
    else
    {
        LevenshteinDistanceWeighted<Float64> calculator;
        PODArray<Float64> from_converted;
        PODArray<Float64> to_converted;

        for (size_t row = 0; row < res_values.size(); row++)
        {
            const auto [from_weights, to_weights] = weights_of_row(row);
            res_values[row] = calculateRow<Float64>(
                calculator, elements.get(row), convertWeights(from_weights, from_converted), convertWeights(to_weights, to_converted), similarity, budget);
        }
    }
    return true;
}

/// If `similarity`, the result is the similarity of the arrays, from 0 to 1, and the distance otherwise.
ColumnPtr executeWeighted(const ArrayColumns & columns, bool similarity, const String & function_name)
{
    /// Every array must have as many weights as elements.
    for (size_t i = 0; i < 2; i++)
    {
        const ColumnArray * hs_column = columns[i];
        const ColumnArray * weights_column = columns[i + 2];
        if (hs_column->hasEqualOffsets(*weights_column))
            continue;

        for (size_t row = 0; row < hs_column->size(); row++)
        {
            const size_t hs_size = hs_column->getSize(row);
            const size_t weights_size = weights_column->getSize(row);
            if (hs_size != weights_size)
                throw Exception(
                    ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                    "Arguments {} ({}, size {}) and {} ({}, size {}) of function {} must be arrays of the same size",
                    toString(i + 1),
                    hs_column->getName(),
                    hs_size,
                    toString(i + 3),
                    weights_column->getName(),
                    weights_size,
                    function_name);
        }
    }

    auto res = ColumnFloat64::create();
    ColumnFloat64::Container & res_values = res->getData();
    res_values.resize(columns[0]->size());

    const auto elements = createElementsOfArrays(*columns[0], *columns[1]);

    const std::function<void()> check_cancellation = makeCancellationCheck(function_name);
    CancellationBudget budget(check_cancellation);

    if (!WeightTypes::any([&]<typename Weight>(const Weight *)
        {
            return tryExecuteWeighted<Weight>(*elements, *columns[2], *columns[3], similarity, res_values, budget);
        }))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Unexpected code branch of function {}. No matching column types for {} and {}",
            function_name,
            columns[2]->getName(),
            columns[3]->getName());

    return res;
}

}

/// arrayLevenshteinDistance([1,2,3,4], [1,3,2,4]) = 2
/// arrayLevenshteinDistanceWeighted([1,2,3,4], [1,3,2,4]) = 2
template <typename T>
class FunctionArrayLevenshtein final : public IFunction
{
public:
    static constexpr auto name = T::name;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionArrayLevenshtein<T>>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return T::arguments; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (requires { T::signature; })
            return T::signature;
        else
            return {};
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        FunctionArgumentDescriptors args_descriptors;
        args_descriptors = FunctionArgumentDescriptors{
            {"from", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isArray), nullptr, "Array"},
            {"to", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isArray), nullptr, "Array"},
            {"from_weights", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isArray), nullptr, "Array"},
            {"to_weights", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isArray), nullptr, "Array"},
        };
        validateFunctionArguments(*this, arguments, args_descriptors);
        VectorWithMemoryTracking<DataTypePtr> nested_types;
        nested_types.reserve(2);
        for (size_t index = 2; index < 4; ++index)
        {
            const DataTypeArray * array_type = checkAndGetDataType<DataTypeArray>(arguments[index].type.get());
            const DataTypePtr nested_type = array_type->getNestedType();
            nested_types.emplace_back(nested_type);
            if (!(isFloat(nested_type) || isInteger(nested_type)))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Argument {} of function {} must be a numeric array. Found {} instead.",
                    toString(index + 1),
                    getName(),
                    nested_type->getName());
            /// There is no kernel for the weights of 512 bits, see `WeightTypes`.
            if (WhichDataType(nested_type).isInt512() || WhichDataType(nested_type).isUInt512())
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Argument {} of function {} must not be an array of 512-bit integers. Found {}.",
                    toString(index + 1),
                    getName(),
                    nested_type->getName());
        }

        if (nested_types[0]->getName() != nested_types[1]->getName())
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Arguments 3 and 4 of function {} must be arrays of the same types. Found {} and {} instead.",
                getName(),
                nested_types[0]->getName(),
                nested_types[1]->getName());
        return make_intrusive<DataTypeFloat64>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        size_t num_arguments = arguments.size();

        Columns holders(num_arguments);
        ArrayColumns columns(num_arguments);

        for (size_t i = 0; i < num_arguments; ++i)
        {
            holders[i] = arguments[i].column->convertToFullColumnIfConst();
            if (holders[i]->size() != input_rows_count)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Function {} has unequal number of rows in columns: "
                    "expected {}, got {} for column {}",
                    getName(),
                    input_rows_count,
                    holders[i]->size(),
                    holders[i]->getName());
            columns[i] = assert_cast<const ColumnArray*>(holders[i].get());
        }
        return execute(columns);
    }
private:
    [[nodiscard]] ColumnPtr execute(const ArrayColumns &) const
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Unknown function {}. "
            "Supported names: 'arrayLevenshteinDistance', 'arrayLevenshteinDistanceWeighted', 'arraySimilarity'",
            getName());
    }
};

struct SimpleLevenshtein
{
    static constexpr auto name{"arrayLevenshteinDistance"};
    static constexpr size_t arguments = 2;
    static constexpr auto signature = "(Array, Array) -> UInt32";
};

template <>
DataTypePtr FunctionArrayLevenshtein<SimpleLevenshtein>::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{
    FunctionArgumentDescriptors args_descriptors;
    args_descriptors = FunctionArgumentDescriptors{
        {"from", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isArray), nullptr, "Array"},
        {"to", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isArray), nullptr, "Array"},
    };
    validateFunctionArguments(*this, arguments, args_descriptors);
    return make_intrusive<DataTypeUInt32>();
}


template <>
ColumnPtr FunctionArrayLevenshtein<SimpleLevenshtein>::execute(const ArrayColumns & columns) const
{
    return executeLevenshtein(columns, getName());
}

struct Weighted
{
    static constexpr auto name{"arrayLevenshteinDistanceWeighted"};
    static constexpr size_t arguments = 4;
    static constexpr auto signature
        = "(Array, Array, Array(T : Integer | Float), Array(T)) -> Float64";
};

template <>
ColumnPtr FunctionArrayLevenshtein<Weighted>::execute(const ArrayColumns & columns) const
{
    return executeWeighted(columns, false, getName());
}

struct Similarity
{
    static constexpr auto name{"arraySimilarity"};
    static constexpr size_t arguments = 4;
    static constexpr auto signature
        = "(Array, Array, Array(T : Integer | Float), Array(T)) -> Float64";
};

template <>
ColumnPtr FunctionArrayLevenshtein<Similarity>::execute(const ArrayColumns & columns) const
{
    return executeWeighted(columns, true, getName());
}

REGISTER_FUNCTION(ArrayLevenshtein)
{
    FunctionDocumentation::Description description_arrayLevDis = "Calculates the Levenshtein distance for two arrays.";
    FunctionDocumentation::Syntax syntax_arrayLevDis = "arrayLevenshteinDistance(from, to)";
    FunctionDocumentation::Arguments arguments_arrayLevDis = {
        {"from", "The first array. [`Array(T)`](/reference/data-types/array)."},
        {"to", "The second array. [`Array(T)`](/reference/data-types/array)."}
    };
    FunctionDocumentation::ReturnedValue returned_value_arrayLevDis = {"Levenshtein distance between the first and the second arrays.", {"Float64"}};
    FunctionDocumentation::Examples example_arrayLevDis = {
        {
            "Usage example",
            "SELECT arrayLevenshteinDistance([1, 2, 4], [1, 2, 3])",
            "1"
        }
    };
    FunctionDocumentation::IntroducedIn introduced_in_arrayLevDis = {25, 4};
    FunctionDocumentation::Category category_arrayLevDis = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation_arrayLevDis = {description_arrayLevDis, syntax_arrayLevDis, arguments_arrayLevDis, {}, returned_value_arrayLevDis, example_arrayLevDis, introduced_in_arrayLevDis, category_arrayLevDis};

    factory.registerFunction<FunctionArrayLevenshtein<SimpleLevenshtein>>(documentation_arrayLevDis);

    FunctionDocumentation::Description description_arrayLevDisW = R"(
Calculates Levenshtein distance for two arrays with custom weights for each element.
The number of elements for the array and its weights should match.
    )";
    FunctionDocumentation::Syntax syntax_arrayLevDisW = "arrayLevenshteinDistanceWeighted(from, to, from_weights, to_weights)";
    FunctionDocumentation::Arguments arguments_arrayLevDisW = {
        {"from", "first array. [`Array(T)`](/reference/data-types/array)."},
        {"to", "second array. [`Array(T)`](/reference/data-types/array)."},
        {"from_weights", "weights for the first array.", {"Array((U)Int*|Float*)"}},
        {"to_weights", "weights for the second array.", {"Array((U)Int*|Float*)"}},
    };
    FunctionDocumentation::ReturnedValue returned_value_arrayLevDisW = {"Levenshtein distance between the first and the second arrays with custom weights for each element", {"Float64"}};
    FunctionDocumentation::IntroducedIn introduced_in_arrayLevDisW = {25, 4};
    FunctionDocumentation::Examples examples_arrayLevDisW = {
        {
            "Usage example",
            "SELECT arrayLevenshteinDistanceWeighted(['A', 'B', 'C'], ['A', 'K', 'L'], [1.0, 2, 3], [3.0, 4, 5])",
            "14"
        }
    };
    FunctionDocumentation::Category category_arrayLevDisW = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation_arrayLevDisW = {description_arrayLevDisW, syntax_arrayLevDisW, arguments_arrayLevDisW, {}, returned_value_arrayLevDisW, examples_arrayLevDisW, introduced_in_arrayLevDisW, category_arrayLevDisW};

    factory.registerFunction<FunctionArrayLevenshtein<Weighted>>(documentation_arrayLevDisW);

    FunctionDocumentation::Description description_arraySim = R"(
Calculates the similarity of two arrays from `0` to `1` based on weighted Levenshtein distance.
)";
    FunctionDocumentation::Syntax syntax_arraySim = "arraySimilarity(from, to, from_weights, to_weights)";
    FunctionDocumentation::Arguments arguments_arraySim = {
        {"from", "first array", {"Array(T)"}},
        {"to", "second array", {"Array(T)"}},
        {"from_weights", "weights for the first array.", {"Array((U)Int*|Float*)"}},
        {"to_weights", "weights for the second array.", {"Array((U)Int*|Float*)"}},
    };
    FunctionDocumentation::ReturnedValue returned_value_arraySim = {"Returns the similarity between `0` and `1` of the two arrays based on the weighted Levenshtein distance", {"Float64"}};
    FunctionDocumentation::Examples examples_arraySim =
    {
            {
            "Usage example",
            "SELECT arraySimilarity(['A', 'B', 'C'], ['A', 'K', 'L'], [1.0, 2, 3], [3.0, 4, 5]);",
            "0.2222222222222222"
            }
    };
    FunctionDocumentation::IntroducedIn introduced_in_arraySim = {25, 4};
    FunctionDocumentation::Category category_arraySim = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation_arraySim = {description_arraySim, syntax_arraySim, arguments_arraySim, {}, returned_value_arraySim, examples_arraySim, introduced_in_arraySim, category_arraySim};

    factory.registerFunction<FunctionArrayLevenshtein<Similarity>>(documentation_arraySim);
}
}
