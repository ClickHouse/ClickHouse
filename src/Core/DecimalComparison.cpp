#include <Core/DecimalComparison.h>

#include <Columns/ColumnDecimal.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeDecimalBase.h>


namespace DB
{

namespace
{

using namespace DecimalComparisonHelper;

#define FOR_INTEGER_TYPES(M) \
    M(UInt8) \
    M(UInt16) \
    M(UInt32) \
    M(UInt64) \
    M(UInt128) \
    M(UInt256) \
    M(UInt512) \
    M(Int8) \
    M(Int16) \
    M(Int32) \
    M(Int64) \
    M(Int128) \
    M(Int256) \
    M(Int512)

#define FOR_DECIMAL_TYPES(M) \
    M(Decimal32) \
    M(Decimal64) \
    M(Decimal128) \
    M(Decimal256) \
    M(Decimal512) \
    M(DateTime64) \
    M(Time64)

/// An argument of a comparison.
struct Argument
{
    /// The type of the values in the column.
    TypeIndex type = TypeIndex::Nothing;
    size_t size_of_value = 0;
    bool is_decimal = false;
    UInt32 scale = 0;
};

/// Returns false if a decimal cannot be compared with this type.
bool getArgument(const IDataType & data_type, Argument & argument)
{
    switch (data_type.getTypeId())
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
            argument.type = TypeIndex::TYPE; \
            argument.size_of_value = sizeof(TYPE); \
            return true;
        FOR_INTEGER_TYPES(DISPATCH)
#undef DISPATCH
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
            argument.type = TypeIndex::TYPE; \
            argument.size_of_value = sizeof(TYPE); \
            argument.is_decimal = true; \
            argument.scale = static_cast<const DataTypeDecimalBase<TYPE> &>(data_type).getScale(); \
            return true;
        FOR_DECIMAL_TYPES(DISPATCH)
#undef DISPATCH
        /// The types whose columns are columns of integers.
        case TypeIndex::Enum8:
            argument.type = TypeIndex::Int8;
            argument.size_of_value = sizeof(Int8);
            return true;
        case TypeIndex::Enum16:
            argument.type = TypeIndex::Int16;
            argument.size_of_value = sizeof(Int16);
            return true;
        case TypeIndex::Date:
            argument.type = TypeIndex::UInt16;
            argument.size_of_value = sizeof(UInt16);
            return true;
        case TypeIndex::DateTime:
            argument.type = TypeIndex::UInt32;
            argument.size_of_value = sizeof(UInt32);
            return true;
        case TypeIndex::Date32:
        case TypeIndex::Time:
            argument.type = TypeIndex::Int32;
            argument.size_of_value = sizeof(Int32);
            return true;
        default:
            return false;
    }
}

/// Brings an argument of a comparison to the common integer type `To`.
/// Returns the values, or nullptr for a constant, which is stored to `value`.
template <typename To>
using PrepareArgument = const To * (*)(const IColumn & column, PaddedPODArray<To> & tmp, To & value);

template <typename To, bool check_overflow, typename From>
const To * prepareArgument(const IColumn & column, PaddedPODArray<To> & tmp, To & value)
{
    using ColumnType = ColumnVectorOrDecimal<From>;

    if (const auto * column_const = checkAndGetColumn<ColumnConst>(&column))
    {
        const auto * data_column = typeid_cast<const ColumnType *>(&column_const->getDataColumn());
        if (!data_column || data_column->empty())
            throwWrongColumn();

        value = convertOneForCompare<To, check_overflow>(data_column->getData()[0]);
        return nullptr;
    }

    const auto * column_vector = typeid_cast<const ColumnType *>(&column);
    if (!column_vector)
        throwWrongColumn();

    const auto & data = column_vector->getData();

    /// The values can be used as they are if they have the same representation: a decimal over the same native type
    /// (`Decimal<To>` is a standard layout class with the value as its only field), or a builtin integer
    /// of the same size (a signed/unsigned pun is allowed by the aliasing rules; `wide::integer` is not).
    constexpr bool same_layout = std::is_same_v<From, To>
        || (is_decimal<From> && std::is_same_v<NativeType<From>, To>)
        || (is_integer<From> && !is_big_int_v<From> && sizeof(From) == sizeof(To));

    constexpr bool needs_check = check_overflow && (sizeof(From) > sizeof(To) || is_unsigned_v<From>);

    if constexpr (same_layout && !needs_check)
    {
        return reinterpret_cast<const To *>(data.data());
    }
    else
    {
        const size_t size = data.size();
        const From * from = data.data();
        tmp.resize(size);
        To * to = tmp.data();

        for (size_t i = 0; i < size; ++i)
            to[i] = convertOneForCompare<To, check_overflow>(from[i]);

        return to;
    }
}

template <typename To, bool check_overflow>
PrepareArgument<To> getPrepareArgument(TypeIndex from)
{
    switch (from)
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
            return &prepareArgument<To, check_overflow, TYPE>;
        FOR_INTEGER_TYPES(DISPATCH)
#undef DISPATCH
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
            /** The common integer type is never narrower than a decimal. */ \
            if constexpr (sizeof(TYPE) <= sizeof(To)) \
                return &prepareArgument<To, check_overflow, TYPE>; \
            else \
                return nullptr;
        FOR_DECIMAL_TYPES(DISPATCH)
#undef DISPATCH
        default:
            return nullptr;
    }
}

template <typename T>
ColumnPtr compareAs(
    DecimalComparisonKernels::Compare<T> compare,
    const IColumn & left,
    const Argument & left_argument,
    const IColumn & right,
    const Argument & right_argument,
    bool check_overflow)
{
    const size_t size = left.size();

    /// The values of the constants are not checked if there are no rows.
    if (size == 0 && !(isColumnConst(left) && isColumnConst(right)))
        return ColumnUInt8::create();

    const auto prepare_left
        = check_overflow ? getPrepareArgument<T, true>(left_argument.type) : getPrepareArgument<T, false>(left_argument.type);
    const auto prepare_right
        = check_overflow ? getPrepareArgument<T, true>(right_argument.type) : getPrepareArgument<T, false>(right_argument.type);
    if (!prepare_left || !prepare_right)
        throwWrongColumn();

    T x{};
    T y{};
    PaddedPODArray<T> tmp_left;
    PaddedPODArray<T> tmp_right;
    const T * a = prepare_left(left, tmp_left, x);
    const T * b = prepare_right(right, tmp_right, y);

    /// The argument with the smaller scale is multiplied; an integer has the scale of zero.
    const bool scale_left = left_argument.scale < right_argument.scale;
    const UInt32 scale_delta = scale_left ? right_argument.scale - left_argument.scale : left_argument.scale - right_argument.scale;
    const T multiplier = static_cast<T>(DecimalUtils::scaleMultiplier<T>(scale_delta));

    return compare(a, x, b, y, multiplier, scale_left, check_overflow, size);
}

#undef FOR_INTEGER_TYPES
#undef FOR_DECIMAL_TYPES

}

ColumnPtr compareDecimalColumns(
    const DecimalComparisonKernels & kernels, const ColumnWithTypeAndName & left, const ColumnWithTypeAndName & right, bool check_overflow)
{
    Argument left_argument;
    Argument right_argument;
    if (!getArgument(*left.type, left_argument) || !getArgument(*right.type, right_argument)
        || (!left_argument.is_decimal && !right_argument.is_decimal))
        return nullptr;

    /// The same type as `DecCompareInt` gives. Note that it is not symmetric: the integer on the right side
    /// is brought to the type of the decimal even if it is wider.
    const size_t size_of_common_type = (!right_argument.is_decimal || left_argument.size_of_value > right_argument.size_of_value)
        ? left_argument.size_of_value
        : right_argument.size_of_value;

    switch (size_of_common_type)
    {
        case 1:
        case 2:
        case 4:
            return compareAs<Int32>(kernels.compare_int32, *left.column, left_argument, *right.column, right_argument, check_overflow);
        case 8:
            return compareAs<Int64>(kernels.compare_int64, *left.column, left_argument, *right.column, right_argument, check_overflow);
        case 16:
            return compareAs<Int128>(kernels.compare_int128, *left.column, left_argument, *right.column, right_argument, check_overflow);
        case 32:
            return compareAs<Int256>(kernels.compare_int256, *left.column, left_argument, *right.column, right_argument, check_overflow);
        case 64:
            return compareAs<Int512>(kernels.compare_int512, *left.column, left_argument, *right.column, right_argument, check_overflow);
        default:
            throwWrongColumn();
    }
}

}
