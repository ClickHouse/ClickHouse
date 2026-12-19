#include <Functions/DecimalMultiplication.h>

#include <Functions/DecimalMultiplicationKernels.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/typeid_cast.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/DecimalFunctions.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Interpreters/Context.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool decimal_multiplication_extends_precision;
}

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
}

namespace
{

using namespace DecimalMultiplication;

#define FOR_DECIMAL_TYPES(M) \
    M(Decimal32) \
    M(Decimal64) \
    M(Decimal128) \
    M(Decimal256) \
    M(Decimal512)

/// An argument: the values of a column, or the value of a constant.
struct Operand
{
    const char * data = nullptr;
    size_t value_size = 0;
    bool is_constant = false;
};

Operand getOperand(const IColumn & column, const IDataType & type)
{
    Operand res;

    const auto * constant = typeid_cast<const ColumnConst *>(&column);
    res.is_constant = constant != nullptr;
    const IColumn & values = constant ? constant->getDataColumn() : column;

    switch (type.getTypeId())
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
        { \
            if (const auto * decimal = typeid_cast<const ColumnDecimal<TYPE> *>(&values)) \
            { \
                res.data = reinterpret_cast<const char *>(decimal->getData().data()); \
                res.value_size = sizeof(TYPE); \
            } \
            break; \
        }
        FOR_DECIMAL_TYPES(DISPATCH)
#undef DISPATCH
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of argument of the multiplication of decimals: {}", type.getName());
    }

    if (!res.data)
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of type {} of the multiplication of decimals",
            column.getName(), type.getName());

    return res;
}

MutableColumnPtr createResult(const IDataType & type, size_t size, char *& data, size_t & value_size)
{
    const UInt32 scale = getDecimalScale(type);

    switch (type.getTypeId())
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
        { \
            auto decimal = ColumnDecimal<TYPE>::create(size, scale); \
            data = reinterpret_cast<char *>(decimal->getData().data()); \
            value_size = sizeof(TYPE); \
            return decimal; \
        }
        FOR_DECIMAL_TYPES(DISPATCH)
#undef DISPATCH
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of result of the multiplication of decimals: {}", type.getName());
    }
}

#undef FOR_DECIMAL_TYPES

template <typename A, typename B, typename R>
Loop selectLoop(bool check_overflow, bool b_is_constant)
{
    /// A product that always fits has no loop with the check.
    static constexpr bool can_overflow = sizeof(A) + sizeof(B) > sizeof(R);
    if constexpr (can_overflow)
    {
        if (check_overflow)
            return b_is_constant ? loop<A, B, R, true, true> : loop<A, B, R, true, false>;
    }

    return b_is_constant ? loop<A, B, R, false, true> : loop<A, B, R, false, false>;
}

/** The loop for operands of `a_size` and `b_size` bytes, the wider one first, and the result of `result_size` bytes,
  * or nullptr if there is no such loop.
  *
  * The result is either of the width of the wider operand, where the product can overflow, or of the next width,
  * where every product fits. The first is the case of a declared precision that is less than the type can hold
  * (`Decimal(10, 2) * Decimal(8, 2)` is `Decimal(18, 4)`), of a product with a `Decimal512`, and of the type
  * of the result as it was before the precision was extended.
  * The rest of the combinations are rare, and `ScaledMultiplication` calculates them.
  */
Loop getLoop(size_t a_size, size_t b_size, size_t result_size, bool check_overflow, bool b_is_constant)
{
#define TRY(A, B, R) \
    if (a_size == sizeof(A) && b_size == sizeof(B) && result_size == sizeof(R)) \
        return selectLoop<A, B, R>(check_overflow, b_is_constant);

    TRY(Int32, Int32, Int32)
    TRY(Int32, Int32, Int64)

    TRY(Int64, Int32, Int64)
    TRY(Int64, Int32, Int128)
    TRY(Int64, Int64, Int64)
    TRY(Int64, Int64, Int128)

    TRY(Int128, Int32, Int128)
    TRY(Int128, Int32, Int256)
    TRY(Int128, Int64, Int128)
    TRY(Int128, Int64, Int256)
    TRY(Int128, Int128, Int128)
    TRY(Int128, Int128, Int256)

    TRY(Int256, Int64, Int256)
    TRY(Int256, Int64, Int512)
    TRY(Int256, Int128, Int256)
    TRY(Int256, Int128, Int512)
    TRY(Int256, Int256, Int256)
    TRY(Int256, Int256, Int512)

    TRY(Int512, Int64, Int512)
    TRY(Int512, Int128, Int512)
    TRY(Int512, Int256, Int512)
    TRY(Int512, Int512, Int512)

#undef TRY

    return nullptr;
}

[[noreturn]] void throwOverflow(DecimalMultiplicationOverflow overflow, const IDataType & result_type)
{
    if (overflow == DecimalMultiplicationOverflow::Precision)
        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow: the result is bigger than {}", result_type.getName());

    throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow");
}

}

bool decimalMultiplicationExtendsPrecision(const ContextPtr & context)
{
    return !context || context->getSettingsRef()[Setting::decimal_multiplication_extends_precision];
}

DataTypePtr getDecimalMultiplicationResultType(const IDataType & left, const IDataType & right, bool extend_precision)
{
    const UInt32 scale = getDecimalScale(left) + getDecimalScale(right);

    if (extend_precision)
    {
        static constexpr UInt32 max_precision = DecimalUtils::max_precision<Decimal512>;

        if (scale > max_precision)
            throw Exception(
                ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                "The product of {} and {} has the scale {}, and the maximum scale of Decimal is {}",
                left.getName(), right.getName(), scale, max_precision);

        const UInt32 precision = std::min(getDecimalPrecision(left) + getDecimalPrecision(right), max_precision);
        return createDecimal<DataTypeDecimal>(precision, scale);
    }

    /// The constructor of the type checks the scale.
    switch (std::max(left.getSizeOfValueInMemory(), right.getSizeOfValueInMemory()))
    {
        case sizeof(Decimal32): return createDecimalMaxPrecision<Decimal32>(scale);
        case sizeof(Decimal64): return createDecimalMaxPrecision<Decimal64>(scale);
        case sizeof(Decimal128): return createDecimalMaxPrecision<Decimal128>(scale);
        case sizeof(Decimal256): return createDecimalMaxPrecision<Decimal256>(scale);
        default: return createDecimalMaxPrecision<Decimal512>(scale);
    }
}

ColumnPtr multiplyDecimals(
    const ColumnWithTypeAndName & left, const ColumnWithTypeAndName & right, const DataTypePtr & result_type,
    DecimalMultiplicationOverflow overflow)
{
    /// The multiplication is commutative, so the wider operand is the first one for the loops.
    Operand a = getOperand(*left.column, *left.type);
    Operand b = getOperand(*right.column, *right.type);
    if (a.value_size < b.value_size || (a.value_size == b.value_size && a.is_constant))
        std::swap(a, b);

    const bool is_constant = a.is_constant && b.is_constant;
    const size_t rows = left.column->size();
    const size_t rows_to_calculate = is_constant ? 1 : rows;

    char * result_data = nullptr;
    size_t result_size = 0;
    MutableColumnPtr result = createResult(*result_type, rows_to_calculate, result_data, result_size);

    const Int32 scale_shift = static_cast<Int32>(getDecimalScale(*result_type))
        - static_cast<Int32>(getDecimalScale(*left.type) + getDecimalScale(*right.type));

    const bool check_overflow = overflow != DecimalMultiplicationOverflow::Ignore;
    bool has_overflow = false;

    Loop loop = nullptr;
    if (scale_shift == 0 && overflow != DecimalMultiplicationOverflow::Precision)
        loop = getLoop(a.value_size, b.value_size, result_size, check_overflow, b.is_constant && !a.is_constant);

    if (loop && !(a.is_constant && !b.is_constant))
    {
        has_overflow = loop(a.data, b.data, result_data, rows_to_calculate);
    }
    else if (loop)
    {
        /// The constant is wider than the values of the column. There are no loops for such a constant: it is repeated
        /// in a buffer that stays in the L1 cache and is given to the loop over two columns, block by block.
        static constexpr size_t max_block_rows = 256;
        const size_t block_rows = std::min(rows_to_calculate, max_block_rows);

        PaddedPODArray<char> repeated(block_rows * a.value_size);
        for (size_t i = 0; i < block_rows; ++i)
            memcpy(repeated.data() + i * a.value_size, a.data, a.value_size);

        for (size_t offset = 0; offset < rows_to_calculate && !has_overflow; offset += block_rows)
        {
            const size_t block = std::min(block_rows, rows_to_calculate - offset);
            has_overflow = loop(repeated.data(), b.data + offset * b.value_size, result_data + offset * result_size, block);
        }
    }
    else
    {
        if (scale_shift > ScaledMultiplication::max_scale_shift || scale_shift < ScaledMultiplication::min_scale_shift)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected scale of the result of the multiplication of {} and {}: {}",
                left.type->getName(), right.type->getName(), result_type->getName());

        const UInt32 max_digits = overflow == DecimalMultiplicationOverflow::Precision ? getDecimalPrecision(*result_type) : 0;
        const ScaledMultiplication multiplication(a.value_size, b.value_size, result_size, scale_shift, max_digits);

        const size_t a_step = a.is_constant ? 0 : a.value_size;
        const size_t b_step = b.is_constant ? 0 : b.value_size;

        for (size_t i = 0; i < rows_to_calculate; ++i)
        {
            if (multiplication.multiply(a.data + i * a_step, b.data + i * b_step, result_data + i * result_size) && check_overflow)
            {
                has_overflow = true;
                break;
            }
        }
    }

    if (has_overflow && check_overflow)
        throwOverflow(overflow, *result_type);

    if (is_constant)
        return ColumnConst::create(std::move(result), rows);
    return result;
}

}
