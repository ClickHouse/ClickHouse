#include <base/defines.h>

#include <Columns/IColumn.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnsNumber.h>

#include <Core/callOnTypeIndex.h>

#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>

#include <Functions/FunctionFactory.h>

#include <Functions/array/FunctionArrayMapped.h>

#include <Common/NaNUtils.h>
#include <Common/findExtreme.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int ILLEGAL_COLUMN;
    extern const int DECIMAL_OVERFLOW;
    extern const int ARGUMENT_OUT_OF_BOUND;
}

enum class AggregateOperation : uint8_t
{
    min,
    max,
    sum,
    average,
    product
};

/**
 * During array aggregation we derive result type from operation.
 * For array min or array max we use array element as result type.
 * For array average we use Float64.
 * For array sum for big integers, we use same type representation, decimal numbers up to 128-bit will use Decimal128, then Decimal256.
 * for floating point numbers Float64, for numeric unsigned Int64, and for numeric signed UInt64.
 */

template <typename ArrayElement, AggregateOperation operation>
struct ArrayAggregateResultImpl;

template <typename ArrayElement>
struct ArrayAggregateResultImpl<ArrayElement, AggregateOperation::min>
{
    using Result = ArrayElement;
};

template <typename ArrayElement>
struct ArrayAggregateResultImpl<ArrayElement, AggregateOperation::max>
{
    using Result = ArrayElement;
};

template <typename ArrayElement>
struct ArrayAggregateResultImpl<ArrayElement, AggregateOperation::average>
{
    using Result = Float64;
};

template <typename ArrayElement>
struct ArrayAggregateResultImpl<ArrayElement, AggregateOperation::product>
{
    using Result = Float64;
};

template <typename ArrayElement>
struct ArrayAggregateResultImpl<ArrayElement, AggregateOperation::sum>
{
    using Result =
        std::conditional_t<std::is_same_v<ArrayElement, Int128>, Int128,
        std::conditional_t<std::is_same_v<ArrayElement, UInt128>, UInt128,
        std::conditional_t<std::is_same_v<ArrayElement, Int256>, Int256,
        std::conditional_t<std::is_same_v<ArrayElement, UInt256>, UInt256,
        std::conditional_t<std::is_same_v<ArrayElement, Int512>, Int512,
        std::conditional_t<std::is_same_v<ArrayElement, UInt512>, UInt512,
        std::conditional_t<std::is_same_v<ArrayElement, Decimal32>, Decimal128,
        std::conditional_t<std::is_same_v<ArrayElement, Decimal64>, Decimal128,
        std::conditional_t<std::is_same_v<ArrayElement, Decimal128>, Decimal128,
        std::conditional_t<std::is_same_v<ArrayElement, Decimal256>, Decimal256,
        std::conditional_t<std::is_same_v<ArrayElement, Decimal512>, Decimal512,
        std::conditional_t<std::is_same_v<ArrayElement, DateTime64>, Decimal128,
        std::conditional_t<is_floating_point<ArrayElement>, Float64,
        std::conditional_t<std::is_signed_v<ArrayElement>, Int64,
            UInt64>>>>>>>>>>>>>>;
};

template <typename ArrayElement, AggregateOperation operation>
using ArrayAggregateResult = typename ArrayAggregateResultImpl<ArrayElement, operation>::Result;

/// Whether the big integer fits in the lower half of its bits as a signed number, so that the product
/// of two such numbers cannot overflow. It looks at the 64-bit items, because comparisons of big integers are slow.
template <typename T>
static bool fitsHalfWidth(const T & x)
{
    using Impl = typename T::_impl;
    constexpr unsigned half = Impl::item_count / 2;
    const UInt64 extension = static_cast<UInt64>(static_cast<Int64>(x.items[Impl::little(half - 1)]) >> 63);
    for (unsigned i = half; i < Impl::item_count; ++i)
        if (x.items[Impl::little(i)] != extension)
            return false;
    return true;
}

/// Multiplies the values of decimals and throws `DECIMAL_OVERFLOW` if the product overflows.
/// `common::mulOverflow` does not detect overflow for big integers, so it is detected by dividing back.
template <typename T>
static T multiplyDecimalValues(T x, T y)
{
    static_assert(is_big_int_v<T> && is_signed_v<T>);

    const T res = common::mulIgnoreOverflow(x, y);
    /// The division is slow, and it is not needed for small factors.
    if (fitsHalfWidth(x) && fitsHalfWidth(y))
        return res;
    if ((x == -1 && y == std::numeric_limits<T>::min()) || (x != 0 && res / x != y))
        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");
    return res;
}

template<AggregateOperation aggregate_operation>
struct ArrayAggregateImpl
{
    static std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments)
    {
        /// Only the direct native sum. Lambdas can throw and decimal addition can overflow.
        if constexpr (aggregate_operation == AggregateOperation::sum)
        {
            if (arguments.size() == 1)
            {
                const auto * array_type = checkAndGetDataType<DataTypeArray>(arguments[0].type.get());
                if (array_type && isNativeNumber(array_type->getNestedType()))
                    return false;
            }
        }
        return {};
    }

    /// Authoritative declarative signature — reduces the array (optionally transformed by a
    /// lambda) with the aggregate operation. `min` / `max` preserve the (possibly lambda-mapped)
    /// element type for any orderable type; `average` / `product` always widen to `Float64`
    /// (numeric, `Enum` or `Interval` input, as `getReturnType` and `executeType` support); `sum` widens the running total via the `arraySumResult` type function.
    static constexpr const char * chooseSignature()
    {
        if constexpr (aggregate_operation == AggregateOperation::min || aggregate_operation == AggregateOperation::max)
            return "(Function((Any, ...), R : Any), Array, ...) -> R OR (Array(T : Any)) -> T";
        else if constexpr (aggregate_operation == AggregateOperation::average || aggregate_operation == AggregateOperation::product)
            return "(Function((Any, ...), Number | Enum | Interval), Array, ...) -> Float64 OR (Array(Number | Enum | Interval)) -> Float64";
        else
            return "(Function((Any, ...), T : Number), Array, ...) -> arraySumResult(T) OR (Array(T : Number)) -> arraySumResult(T)";
    }
    static constexpr auto signature = chooseSignature();

    static bool needBoolean() { return false; }
    static bool needExpression() { return false; }
    static bool needOneArray() { return false; }

    static DataTypePtr getReturnType(const DataTypePtr & expression_return, const DataTypePtr & /*array_element*/)
    {
        if constexpr (aggregate_operation == AggregateOperation::max || aggregate_operation == AggregateOperation::min)
        {
            return expression_return;
        }

        DataTypePtr result;

        auto call = [&](const auto & types)
        {
            using Types = std::decay_t<decltype(types)>;
            using DataType = typename Types::LeftType;

            if constexpr (!IsDataTypeDateOrDateTimeOrTime<DataType>)
            {
                if constexpr (aggregate_operation == AggregateOperation::average || aggregate_operation == AggregateOperation::product)
                {
                    result = make_intrusive<DataTypeFloat64>();

                    return true;
                }
                else if constexpr (IsDataTypeNumber<DataType>)
                {
                    using NumberReturnType = ArrayAggregateResult<typename DataType::FieldType, aggregate_operation>;
                    result = make_intrusive<DataTypeNumber<NumberReturnType>>();

                    return true;
                }
                else if constexpr (IsDataTypeDecimal<DataType>)
                {
                    using DecimalReturnType = ArrayAggregateResult<typename DataType::FieldType, aggregate_operation>;
                    UInt32 scale = getDecimalScale(*expression_return);
                    result = make_intrusive<DataTypeDecimal<DecimalReturnType>>(static_cast<UInt32>(DecimalUtils::max_precision<DecimalReturnType>), scale);

                    return true;
                }
            }
            return false;
        };

        if (!callOnIndexAndDataType<void>(expression_return->getTypeId(), call))
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "array aggregation function cannot be performed on type {}",
                expression_return->getName());
        }

        return result;
    }

    /// Reduce each supported fixed-width array slice directly with findExtreme* instead of per-element compareAt.
    /// Decimal and DateTime64 columns use their native representation and preserve the source scale in the result.
    template <typename Element>
    requires(has_find_extreme_implementation<Element> || underlying_has_find_extreme_implementation<Element>)
    static bool executeMinOrMaxFindExtreme(
        const ColumnPtr & mapped, ColumnArray::OffsetsView offsets, const IDataType & result_type, ColumnPtr & res_ptr)
    {
        using ColVecType = ColumnVectorOrDecimal<Element>;

        const ColVecType * column = checkAndGetColumn<ColVecType>(&*mapped);
        if (!column)
            return false;

        /// An Enum (an Int8 or Int16 column here) defaults to its lowest member, not to the column zero.
        Element default_value{};
        if (!result_type.isDefaultInsertTrivial())
        {
            auto default_column = result_type.createColumn();
            result_type.insertDefaultInto(*default_column);
            default_value = assert_cast<const ColVecType &>(*default_column).getData()[0];
        }

        const Element * data = column->getData().data();

        typename ColVecType::MutablePtr res_column;
        if constexpr (is_decimal<Element>)
            res_column = ColVecType::create(offsets.size(), column->getScale());
        else
            res_column = ColVecType::create(offsets.size());

        typename ColVecType::Container & res = res_column->getData();

        size_t pos = 0;
        for (size_t i = 0; i < offsets.size(); ++i)
        {
            const size_t end_of_array = offsets[i];

            /// Array is empty
            if (pos == end_of_array)
            {
                res[i] = default_value;
                continue;
            }

            std::optional<Element> result;
            if constexpr (aggregate_operation == AggregateOperation::min)
                result = findExtremeMin(data, pos, end_of_array);
            else
                result = findExtremeMax(data, pos, end_of_array);
            chassert(result.has_value());

            if constexpr (is_floating_point<Element>)
            {
                /// findExtreme* returns NaN only if all elements are NaN; the generic path returns the first of them.
                if (isNaN(*result))
                    result = data[pos];
                /// A zero result may be either 0.0 or -0.0 depending on reduction order; take the first zero in the array.
                else if (*result == Element{})
                {
                    for (size_t j = pos; j < end_of_array; ++j)
                    {
                        if (data[j] == Element{})
                        {
                            result = data[j];
                            break;
                        }
                    }
                }
            }

            res[i] = *result;
            pos = end_of_array;
        }

        res_ptr = std::move(res_column);
        return true;
    }

    template <AggregateOperation op = aggregate_operation>
    requires(op == AggregateOperation::min || op == AggregateOperation::max)
    static void executeMinOrMax(
        const ColumnPtr & mapped, ColumnArray::OffsetsView offsets, const IDataType & result_type, ColumnPtr & res_ptr)
    {
        const bool trivial_default = result_type.isDefaultInsertTrivial();

        const ColumnConst * const_column = checkAndGetColumn<ColumnConst>(&*mapped);
        if (const_column)
        {
            MutableColumnPtr res_column = const_column->getDataColumn().cloneEmpty();
            const Field field = const_column->getField();
            UInt64 pos = 0;
            size_t first_non_empty = 0;
            for (size_t i = 0; i < offsets.size(); ++i)
            {
                const auto end_of_array = offsets[i];
                if (pos == end_of_array)
                {
                    if (first_non_empty < i)
                        res_column->insertMany(field, i - first_non_empty);
                    if (trivial_default)
                        res_column->insertDefault();
                    else
                        result_type.insertDefaultInto(*res_column);

                    first_non_empty = i + 1;
                }

                pos = end_of_array;
            }

            if (first_non_empty < offsets.size())
                res_column->insertMany(field, offsets.size() - first_non_empty);

            res_ptr = std::move(res_column);
            return;
        }

        if (executeMinOrMaxFindExtreme<UInt8>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<UInt16>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<UInt32>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<UInt64>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Int8>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Int16>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Int32>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Int64>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<UInt128>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<UInt256>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Int128>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Int256>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Float32>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Float64>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Decimal32>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Decimal64>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Decimal128>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<Decimal256>(mapped, offsets, result_type, res_ptr)
            || executeMinOrMaxFindExtreme<DateTime64>(mapped, offsets, result_type, res_ptr))
            return;

        MutableColumnPtr res_column = mapped->cloneEmpty();
        static constexpr int nan_null_direction_hint = aggregate_operation == AggregateOperation::min ? 1 : -1;

        /// TODO: Introduce row_begin and row_end to getPermutation or an equivalent function to use that instead
        /// (same use case as SingleValueDataBase::getSmallestIndex)
        UInt64 start_of_array = 0;
        for (auto end_of_array : offsets)
        {
            /// Array is empty
            if (start_of_array == end_of_array)
            {
                if (trivial_default)
                    res_column->insertDefault();
                else
                    result_type.insertDefaultInto(*res_column);
                continue;
            }

            UInt64 index = start_of_array;
            for (UInt64 i = index + 1; i < end_of_array; i++)
            {
                if constexpr (aggregate_operation == AggregateOperation::min)
                {
                    if ((mapped->compareAt(i, index, *mapped, nan_null_direction_hint) < 0))
                        index = i;
                }
                else
                {
                    if ((mapped->compareAt(i, index, *mapped, nan_null_direction_hint) > 0))
                        index = i;
                }
            }

            res_column->insertFrom(*mapped, index);
            start_of_array = end_of_array;
        }

        chassert(res_column->size() == offsets.size());
        res_ptr = std::move(res_column);
    }

    /// Integers are multiplied in `Float64`, the result type, because their product could overflow.
    /// Decimals are multiplied exactly, like with `*`, so that the product is not rounded at each step.
    template <typename Element>
    static bool executeProduct(const ColumnPtr & mapped, ColumnArray::OffsetsView offsets, ColumnPtr & res_ptr)
    {
        using ColVecType = ColumnVectorOrDecimal<Element>;
        /// The decimal type of the sum, which is wide enough for the product of a few decimals.
        using DecimalProduct = ArrayAggregateResult<Element, AggregateOperation::sum>;

        const ColumnConst * column_const = nullptr;
        const ColVecType * column = checkAndGetColumn<ColVecType>(&*mapped);
        if (!column)
        {
            column_const = checkAndGetColumnConst<ColVecType>(&*mapped);
            if (!column_const)
                return false;
            column = checkAndGetColumn<ColVecType>(&column_const->getDataColumn());
        }

        const auto & data = column->getData();
        auto get_value = [&](size_t row)
        {
            if constexpr (is_decimal<Element>)
                return static_cast<typename DecimalProduct::NativeType>(data[row].value);
            else
                return static_cast<Float64>(data[row]);
        };

        auto product_of = [&](size_t size, auto && get_element) -> Float64
        {
            auto product = get_element(0);
            for (size_t j = 1; j < size; ++j)
            {
                if constexpr (is_decimal<Element>)
                    product = multiplyDecimalValues(product, get_element(j));
                else
                    product *= get_element(j);
            }

            if constexpr (is_decimal<Element>)
            {
                const size_t result_scale = column->getScale() * size;
                if (unlikely(result_scale > DecimalUtils::max_precision<DecimalProduct>))
                    throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Scale {} is out of bounds (max scale: {})",
                                    result_scale, DecimalUtils::max_precision<DecimalProduct>);

                return DecimalUtils::convertTo<Float64>(DecimalProduct(product), static_cast<UInt32>(result_scale));
            }
            else if constexpr (!is_floating_point<Element>)
            {
                /// A product of integers is NaN only if it reached infinity before a zero element, so it is exactly zero.
                if (isNaN(product))
                    return 0.0;
                /// A product of integers is never `-0`, unlike a product of `Float64`.
                return product + 0.0;
            }
            else
            {
                return product;
            }
        };

        auto res_column = ColumnFloat64::create(offsets.size());
        auto & res = res_column->getData();

        const auto const_value = column_const ? get_value(0) : decltype(get_value(0)){};

        size_t pos = 0;
        for (size_t i = 0; i < offsets.size(); ++i)
        {
            const size_t size = offsets[i] - pos;

            /// The product of an empty array is 0.
            if (size == 0)
                res[i] = 0;
            else if (column_const)
                res[i] = product_of(size, [&](size_t) { return const_value; });
            else
                res[i] = product_of(size, [&](size_t j) { return get_value(pos + j); });

            pos = offsets[i];
        }

        res_ptr = std::move(res_column);
        return true;
    }

    template <typename Element>
    static NO_SANITIZE_UNDEFINED bool executeType(const ColumnPtr & mapped, ColumnArray::OffsetsView offsets, ColumnPtr & res_ptr)
    {
        /// Min, Max and Product are implemented in different functions
        static_assert(aggregate_operation == AggregateOperation::sum || aggregate_operation == AggregateOperation::average);
        using ResultType = ArrayAggregateResult<Element, aggregate_operation>;
        using ColVecType = ColumnVectorOrDecimal<Element>;
        using ColVecResultType = ColumnVectorOrDecimal<ResultType>;

        /// For average of array we return Float64 as result, but we want to keep precision
        /// so we convert to Float64 as last step, but intermediate value is represented as result of sum operation
        using AggregationType = ArrayAggregateResult<Element, AggregateOperation::sum>;

        const ColVecType * column = checkAndGetColumn<ColVecType>(&*mapped);

        /// Constant case.
        if (!column)
        {
            const ColumnConst * column_const = checkAndGetColumnConst<ColVecType>(&*mapped);

            if (!column_const)
                return false;

            const AggregationType x = static_cast<AggregationType>(column_const->template getValue<Element>()); // NOLINT
            const ColVecType * column_typed = checkAndGetColumn<ColVecType>(&column_const->getDataColumn());

            typename ColVecResultType::MutablePtr res_column;
            if constexpr (is_decimal<Element>)
                res_column = ColVecResultType::create(offsets.size(), column_typed->getScale());
            else
                res_column = ColVecResultType::create(offsets.size());

            auto & res = res_column->getData();

            size_t pos = 0;
            for (size_t i = 0; i < offsets.size(); ++i)
            {
                const size_t array_size = offsets[i] - pos;

                if (array_size == 0)
                {
                    res[i] = {};
                    continue;
                }

                if constexpr (aggregate_operation == AggregateOperation::sum)
                {
                    /// Just multiply the value by array size.
                    res[i] = x * static_cast<ResultType>(array_size);
                }
                else if constexpr (aggregate_operation == AggregateOperation::average)
                {
                    if constexpr (is_decimal<Element>)
                    {
                        res[i] = DecimalUtils::convertTo<ResultType>(x, column_typed->getScale());
                    }
                    else
                    {
                        res[i] = static_cast<ResultType>(x);
                    }
                }

                pos = offsets[i];
            }

            res_ptr = std::move(res_column);
            return true;
        }

        const auto & data = column->getData();

        typename ColVecResultType::MutablePtr res_column;
        if constexpr (is_decimal<Element>)
            res_column = ColVecResultType::create(offsets.size(), column->getScale());
        else
            res_column = ColVecResultType::create(offsets.size());

        typename ColVecResultType::Container & res = res_column->getData();

        size_t pos = 0;
        for (size_t i = 0; i < offsets.size(); ++i)
        {
            AggregationType aggregate_value{};

            /// Array is empty
            if (offsets[i] == pos)
            {
                if constexpr (is_decimal<AggregationType>)
                    res[i] = aggregate_value.value;
                else
                    res[i] = static_cast<ResultType>(aggregate_value);
                continue;
            }

            size_t count = 1;
            aggregate_value = static_cast<AggregationType>(data[pos]); // NOLINT
            ++pos;

            for (; pos < offsets[i]; ++pos)
            {
                auto element = data[pos];

                aggregate_value += static_cast<AggregationType>(element);

                ++count;
            }

            if constexpr (aggregate_operation == AggregateOperation::average)
            {
                if constexpr (is_decimal<Element>)
                {
                    res[i] = DecimalUtils::convertTo<ResultType>(aggregate_value, column->getScale()) / static_cast<ResultType>(count);
                }
                else
                {
                    res[i] = static_cast<ResultType>(aggregate_value) / static_cast<ResultType>(count);
                }
            }
            else
            {
                res[i] = static_cast<ResultType>(aggregate_value);
            }
        }

        res_ptr = std::move(res_column);
        return true;
    }

    static ColumnPtr execute(const ColumnArray & array, ColumnPtr mapped, const DataTypePtr & result_type)
    {
        IColumn::OffsetsView offsets = array.getOffsets();
        ColumnPtr res;

        if constexpr (aggregate_operation == AggregateOperation::min || aggregate_operation == AggregateOperation::max)
        {
            executeMinOrMax(mapped, offsets, *result_type, res);
            return res;
        }
        else if constexpr (aggregate_operation == AggregateOperation::product)
        {
            if (executeProduct<UInt8>(mapped, offsets, res) ||
                executeProduct<UInt16>(mapped, offsets, res) ||
                executeProduct<UInt32>(mapped, offsets, res) ||
                executeProduct<UInt64>(mapped, offsets, res) ||
                executeProduct<UInt128>(mapped, offsets, res) ||
                executeProduct<UInt256>(mapped, offsets, res) ||
                executeProduct<UInt512>(mapped, offsets, res) ||
                executeProduct<Int8>(mapped, offsets, res) ||
                executeProduct<Int16>(mapped, offsets, res) ||
                executeProduct<Int32>(mapped, offsets, res) ||
                executeProduct<Int64>(mapped, offsets, res) ||
                executeProduct<Int128>(mapped, offsets, res) ||
                executeProduct<Int256>(mapped, offsets, res) ||
                executeProduct<Int512>(mapped, offsets, res) ||
                executeProduct<BFloat16>(mapped, offsets, res) ||
                executeProduct<Float32>(mapped, offsets, res) ||
                executeProduct<Float64>(mapped, offsets, res) ||
                executeProduct<Decimal32>(mapped, offsets, res) ||
                executeProduct<Decimal64>(mapped, offsets, res) ||
                executeProduct<Decimal128>(mapped, offsets, res) ||
                executeProduct<Decimal256>(mapped, offsets, res) ||
                executeProduct<Decimal512>(mapped, offsets, res) ||
                executeProduct<DateTime64>(mapped, offsets, res))
            {
                return res;
            }
        }
        else
        {
            if (executeType<UInt8>(mapped, offsets, res) ||
                executeType<UInt16>(mapped, offsets, res) ||
                executeType<UInt32>(mapped, offsets, res) ||
                executeType<UInt64>(mapped, offsets, res) ||
                executeType<UInt128>(mapped, offsets, res) ||
                executeType<UInt256>(mapped, offsets, res) ||
                executeType<UInt512>(mapped, offsets, res) ||
                executeType<Int8>(mapped, offsets, res) ||
                executeType<Int16>(mapped, offsets, res) ||
                executeType<Int32>(mapped, offsets, res) ||
                executeType<Int64>(mapped, offsets, res) ||
                executeType<Int128>(mapped, offsets, res) ||
                executeType<Int256>(mapped, offsets, res) ||
                executeType<Int512>(mapped, offsets, res) ||
                executeType<BFloat16>(mapped, offsets, res) ||
                executeType<Float32>(mapped, offsets, res) ||
                executeType<Float64>(mapped, offsets, res) ||
                executeType<Decimal32>(mapped, offsets, res) ||
                executeType<Decimal64>(mapped, offsets, res) ||
                executeType<Decimal128>(mapped, offsets, res) ||
                executeType<Decimal256>(mapped, offsets, res) ||
                executeType<Decimal512>(mapped, offsets, res) ||
                executeType<DateTime64>(mapped, offsets, res))
            {
                return res;
            }
        }

        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column for arraySum: {}", mapped->getName());
    }
};

struct NameArrayMin { static constexpr auto name = "arrayMin"; };
using FunctionArrayMin = FunctionArrayMapped<ArrayAggregateImpl<AggregateOperation::min>, NameArrayMin>;

struct NameArrayMax { static constexpr auto name = "arrayMax"; };
using FunctionArrayMax = FunctionArrayMapped<ArrayAggregateImpl<AggregateOperation::max>, NameArrayMax>;

struct NameArraySum { static constexpr auto name = "arraySum"; };
using FunctionArraySum = FunctionArrayMapped<ArrayAggregateImpl<AggregateOperation::sum>, NameArraySum>;

struct NameArrayAverage { static constexpr auto name = "arrayAvg"; };
using FunctionArrayAverage = FunctionArrayMapped<ArrayAggregateImpl<AggregateOperation::average>, NameArrayAverage>;

struct NameArrayProduct { static constexpr auto name = "arrayProduct"; };
using FunctionArrayProduct = FunctionArrayMapped<ArrayAggregateImpl<AggregateOperation::product>, NameArrayProduct>;

REGISTER_FUNCTION(ArrayAggregation)
{
    FunctionDocumentation::Description description_min = R"(
Returns the minimum element in the source array.

If a lambda function `func` is specified, returns the minimum element of the lambda results.
    )";
    FunctionDocumentation::Syntax syntax_min = "arrayMin([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])";
    FunctionDocumentation::Arguments arguments_min = {
        {"func(x[, y1, ..., yN])", "Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`).", {"Lambda function"}},
        {"source_arr", "The source array to process.", {"Array(T)"}},
        {"cond1_arr, ...", "Optional. N condition arrays providing additional arguments to the lambda function.", {"Array(T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_min = {"Returns the minimum element in the source array, or the minimum element of the lambda results if provided."};
    FunctionDocumentation::Examples examples_min = {
        {"Basic example", "SELECT arrayMin([5, 3, 2, 7]);", "2"},
        {"Usage with lambda function", "SELECT arrayMin(x, y -> x/y, [4, 8, 12, 16], [1, 2, 1, 2]);", "4"},
    };
    FunctionDocumentation::IntroducedIn introduced_in_min = {21, 1};
    FunctionDocumentation::Category category_min = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation_min = {description_min, syntax_min, arguments_min, {}, returned_value_min, examples_min, introduced_in_min, category_min};

    factory.registerFunction<FunctionArrayMin>(documentation_min);

    FunctionDocumentation::Description description_max = R"(
Returns the maximum element in the source array.

If a lambda function `func` is specified, returns the maximum element of the lambda results.
    )";
    FunctionDocumentation::Syntax syntax_max = "arrayMax([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])";
    FunctionDocumentation::Arguments arguments_max = {
        {"func(x[, y1, ..., yN])", "Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`).", {"Lambda function"}},
        {"source_arr", "The source array to process.", {"Array(T)"}},
        {"[, cond1_arr, ... , condN_arr]", "Optional. N condition arrays providing additional arguments to the lambda function.", {"Array(T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_max = {"Returns the maximum element in the source array, or the maximum element of the lambda results if provided."};
    FunctionDocumentation::Examples examples_max = {
        {"Basic example", "SELECT arrayMax([5, 3, 2, 7]);", "7"},
        {"Usage with lambda function", "SELECT arrayMax(x, y -> x/y, [4, 8, 12, 16], [1, 2, 1, 2]);", "12"},
    };
    FunctionDocumentation::IntroducedIn introduced_in_max = {21, 1};
    FunctionDocumentation::Category category_max = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation_max = {description_max, syntax_max, arguments_max, {}, returned_value_max, examples_max, introduced_in_max, category_max};

    factory.registerFunction<FunctionArrayMax>(documentation_max);

    FunctionDocumentation::Description description_sum = R"(
Returns the sum of elements in the source array.

If a lambda function `func` is specified, returns the sum of elements of the lambda results.
    )";
    FunctionDocumentation::Syntax syntax_sum = "arraySum([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])";
    FunctionDocumentation::Arguments arguments_sum = {
        {"func(x[, y1, ..., yN])", "Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`).", {"Lambda function"}},
        {"source_arr", "The source array to process.", {"Array(T)"}},
        {", cond1_arr, ... , condN_arr]", "Optional. N condition arrays providing additional arguments to the lambda function.", {"Array(T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_sum = {"Returns the sum of elements in the source array, or the sum of elements of the lambda results if provided."};
    FunctionDocumentation::Examples examples_sum = {
        {"Basic example", "SELECT arraySum([1, 2, 3, 4]);", "10"},
        {"Usage with lambda function", "SELECT arraySum(x, y -> x+y, [1, 1, 1, 1], [1, 1, 1, 1]);", "8"},
    };
    FunctionDocumentation::IntroducedIn introduced_in_sum = {21, 1};
    FunctionDocumentation::Category category_sum = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation_sum = {description_sum, syntax_sum, arguments_sum, {}, returned_value_sum, examples_sum, introduced_in_sum, category_sum};

    factory.registerFunction<FunctionArraySum>(documentation_sum);

    FunctionDocumentation::Description description_avg = R"(
Returns the average of elements in the source array.

If a lambda function `func` is specified, returns the average of elements of the lambda results.
    )";
    FunctionDocumentation::Syntax syntax_avg = "arrayAvg([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])";
    FunctionDocumentation::Arguments arguments_avg = {
        {"func(x[, y1, ..., yN])", "Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`).", {"Lambda function"}},
        {"source_arr", "The source array to process.", {"Array(T)"}},
        {"[, cond1_arr, ... , condN_arr]", "Optional. N condition arrays providing additional arguments to the lambda function.", {"Array(T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_avg = {"Returns the average of elements in the source array, or the average of elements of the lambda results if provided.", {"Float64"}};
    FunctionDocumentation::Examples examples_avg = {
        {"Basic example", "SELECT arrayAvg([1, 2, 3, 4]);", "2.5"},
        {"Usage with lambda function", "SELECT arrayAvg(x, y -> x*y, [2, 3], [2, 3]) AS res;", "6.5"},
    };
    FunctionDocumentation::IntroducedIn introduced_in_avg = {21, 1};
    FunctionDocumentation::Category category_avg = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation_avg = {description_avg, syntax_avg, arguments_avg, {}, returned_value_avg, examples_avg, introduced_in_avg, category_avg};

    factory.registerFunction<FunctionArrayAverage>(documentation_avg);

    FunctionDocumentation::Description description_prod = R"(
Returns the product of elements in the source array.

If a lambda function `func` is specified, returns the product of elements of the lambda results.
    )";
    FunctionDocumentation::Syntax syntax_prod = "arrayProduct([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])";
    FunctionDocumentation::Arguments arguments_prod = {
        {"func(x[, y1, ..., yN])", "Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`).", {"Lambda function"}},
        {"source_arr", "The source array to process.", {"Array(T)"}},
        {"[, cond1_arr, ... , condN_arr]", "Optional. N condition arrays providing additional arguments to the lambda function.", {"Array(T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_prod = {"Returns the product of elements in the source array, or the product of elements of the lambda results if provided.", {"Float64"}};
    FunctionDocumentation::Examples examples_prod = {
        {"Basic example", "SELECT arrayProduct([1, 2, 3, 4]);", "24"},
        {"Usage with lambda function", "SELECT arrayProduct(x, y -> x+y, [2, 2], [2, 2]) AS res;", "16"},
    };
    FunctionDocumentation::IntroducedIn introduced_in_prod = {21, 1};
    FunctionDocumentation::Category category_prod = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation_prod = {description_prod, syntax_prod, arguments_prod, {}, returned_value_prod, examples_prod, introduced_in_prod, category_prod};

    factory.registerFunction<FunctionArrayProduct>(documentation_prod);
}

}
