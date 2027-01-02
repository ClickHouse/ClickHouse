#include <Functions/FunctionBinaryArithmetic.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnVector.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/typeid_cast.h>
#include <Core/AccurateComparison.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_DIVISION;
    extern const int LOGICAL_ERROR;
}

bool divisionOfConstantsThrows(const IFunctionBase & function, const ColumnsWithTypeAndName & arguments)
{
    /// The constants of a header have no rows.
    ColumnsWithTypeAndName single_row = arguments;
    for (auto & argument : single_row)
        argument.column = argument.column->cloneResized(1);

    try
    {
        Exception::SuppressErrorCodesScope suppress_error_codes;
        (void)function.prepare(single_row)->execute(single_row, function.getResultType(), 1, /* dry_run = */ true);
        return false;
    }
    catch (const Exception & e)
    {
        return e.code() == ErrorCodes::ILLEGAL_DIVISION;
    }
}

namespace impl_
{

namespace
{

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
    M(Decimal512)

/// The data of a `ColumnVector` or a `ColumnDecimal` with the elements of the specified type,
/// or nullptr if the column is something else.
const char * tryGetData(const IColumn & column, TypeIndex type)
{
    switch (type)
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
        { \
            const auto * vector = typeid_cast<const ColumnVector<TYPE> *>(&column); \
            return vector ? reinterpret_cast<const char *>(vector->getData().data()) : nullptr; \
        }
        FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
        { \
            const auto * decimal = typeid_cast<const ColumnDecimal<TYPE> *>(&column); \
            return decimal ? reinterpret_cast<const char *>(decimal->getData().data()) : nullptr; \
        }
        FOR_DECIMAL_TYPES(DISPATCH)
#undef DISPATCH
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of argument of an arithmetic kernel: {}", type);
    }
}

MutableColumnPtr createVector(TypeIndex type, size_t size, char *& data)
{
    switch (type)
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
        { \
            auto vector = ColumnVector<TYPE>::create(size); \
            data = reinterpret_cast<char *>(vector->getData().data()); \
            return vector; \
        }
        FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of result of an arithmetic kernel: {}", type);
    }
}

MutableColumnPtr createDecimal(TypeIndex type, size_t size, UInt32 scale, char *& data)
{
    switch (type)
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
        { \
            auto decimal = ColumnDecimal<TYPE>::create(size, scale); \
            data = reinterpret_cast<char *>(decimal->getData().data()); \
            return decimal; \
        }
        FOR_DECIMAL_TYPES(DISPATCH)
#undef DISPATCH
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of result of a decimal arithmetic kernel: {}", type);
    }
}

DataTypePtr createNumberType(TypeIndex type)
{
    switch (type)
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
            return make_intrusive<DataType##TYPE>();
        FOR_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of an arithmetic kernel: {}", type);
    }
}

template <typename... DataTypes>
ssize_t findDataType(TypeList<DataTypes...>, const IDataType & type)
{
    ssize_t index = 0;
    auto is_found = [&index](bool matches)
    {
        if (!matches)
            ++index;
        return matches;
    };
    const bool found = (is_found(typeid_cast<const DataTypes *>(&type) != nullptr) || ...);
    return found ? index : -1;
}

/** Converts a block of an argument of a decimal operation to the native type of the result.
  *
  * The operation runs in the native width of the decimal result, so an operand that does not survive the
  * narrowing into that width would wrap and make the result silently wrong: it is an overflow.
  * Only the conversions that can lose information are checked. The rows marked in `skip` are not checked:
  * these are the rows with a `NULL` divisor, where the operation is not calculated.
  *
  * Returns the number of the rows before the first one that does not fit (`size` if all of them fit).
  * It does not throw by itself, because the operation on the rows before that one must be calculated first:
  * if it fails on one of them, that is the error to report, as if the rows were processed one by one.
  */
using Converter = size_t (*)(const char * from, char * to, size_t size, bool check, const UInt8 * skip);

template <typename From, typename To>
size_t convertToNative(const char * from, char * to, size_t size, bool check, const UInt8 * skip)
{
    const From * from_data = reinterpret_cast<const From *>(from);
    To * to_data = reinterpret_cast<To *>(to);

    /// Whether there are values of `From` that `To` cannot hold.
    constexpr bool can_lose = sizeof(From) > sizeof(To)
        || (is_signed_v<From> != is_signed_v<To> && (is_signed_v<From> || sizeof(From) == sizeof(To)));

    if constexpr (can_lose)
    {
        if (check)
        {
            for (size_t i = 0; i < size; ++i)
            {
                const To result = static_cast<To>(from_data[i]);

                if (!accurate::equalsOp(from_data[i], result) && !(skip && skip[i]))
                    return i;

                to_data[i] = result;
            }

            return size;
        }
    }

    for (size_t i = 0; i < size; ++i)
        to_data[i] = static_cast<To>(from_data[i]);

    return size;
}

[[noreturn]] void throwOperandDoesNotFit(size_t native_size)
{
    throw Exception(
        ErrorCodes::DECIMAL_OVERFLOW, "Decimal math overflow: the operand does not fit into the {} bits of the result", native_size * 8);
}

/// Returns nullptr if the type is already `To`.
template <typename To>
Converter getConverterTo(TypeIndex from)
{
    switch (from)
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
            return std::is_same_v<TYPE, To> ? nullptr : convertToNative<TYPE, To>;
        FOR_INTEGER_TYPES(DISPATCH)
#undef DISPATCH
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of argument of a decimal arithmetic kernel: {}", from);
    }
}

/// The type that the values of the type are stored in.
TypeIndex getNativeType(TypeIndex type)
{
    switch (type)
    {
        case TypeIndex::Decimal32: return TypeIndex::Int32;
        case TypeIndex::Decimal64: return TypeIndex::Int64;
        case TypeIndex::Decimal128: return TypeIndex::Int128;
        case TypeIndex::Decimal256: return TypeIndex::Int256;
        case TypeIndex::Decimal512: return TypeIndex::Int512;
        default: return type;
    }
}

size_t getSizeOfInteger(TypeIndex type)
{
    switch (type)
    {
#define DISPATCH(TYPE) \
        case TypeIndex::TYPE: \
            return sizeof(TYPE);
        FOR_INTEGER_TYPES(DISPATCH)
#undef DISPATCH
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of argument of a decimal arithmetic kernel: {}", type);
    }
}

/// The conversion from the type of an argument to the native type of the `Decimal` type of the result.
Converter getConverter(TypeIndex from, TypeIndex result)
{
    const TypeIndex native_from = getNativeType(from);

    switch (result)
    {
        case TypeIndex::Decimal32: return getConverterTo<Int32>(native_from);
        case TypeIndex::Decimal64: return getConverterTo<Int64>(native_from);
        case TypeIndex::Decimal128: return getConverterTo<Int128>(native_from);
        case TypeIndex::Decimal256: return getConverterTo<Int256>(native_from);
        case TypeIndex::Decimal512: return getConverterTo<Int512>(native_from);
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of result of a decimal arithmetic kernel: {}", result);
    }
}

#undef FOR_INTEGER_TYPES
#undef FOR_DECIMAL_TYPES

/// For an operation that has no loop for a constant argument (see `NumericKernels`): repeats the constant
/// in a buffer and gives it as a column to the loop over two columns, block by block. The loop calculates
/// every row from the same two values as a loop for a constant would.
void runLoopWithConstant(
    NumericKernels::Loop loop, bool constant_is_left,
    const char * constant, size_t constant_size, const char * column, size_t column_size, char * result, size_t result_size,
    size_t size, std::optional<NullMapView> right_nullmap)
{
    /// The buffer of a block stays in the L1 cache. The loop takes the null map of the divisor
    /// for all the rows at once, so with a null map there is one block.
    static constexpr size_t max_block_rows = 256;
    const size_t block_rows = right_nullmap ? size : std::min(size, max_block_rows);

    PaddedPODArray<char> repeated(block_rows * constant_size);
    for (size_t i = 0; i < block_rows; ++i)
        memcpy(repeated.data() + i * constant_size, constant, constant_size);

    for (size_t offset = 0; offset < size; offset += block_rows)
    {
        const size_t rows = std::min(block_rows, size - offset);
        const char * column_block = column + offset * column_size;

        if (constant_is_left)
            loop(repeated.data(), column_block, result + offset * result_size, rows, right_nullmap);
        else
            loop(column_block, repeated.data(), result + offset * result_size, rows, right_nullmap);
    }
}

}

ColumnPtr executeNumericKernels(
    const NumericKernels & kernels, const IColumn & left, const IColumn & right, std::optional<NullMapView> right_nullmap, NullMap * result_nullmap)
{
    const auto * left_const = typeid_cast<const ColumnConst *>(&left);
    const auto * right_const = typeid_cast<const ColumnConst *>(&right);

    const char * left_data = tryGetData(left_const ? left_const->getDataColumn() : left, kernels.left);
    const char * right_data = tryGetData(right_const ? right_const->getDataColumn() : right, kernels.right);

    if (!left_data || !right_data)
        return nullptr;

    if (kernels.shouldSwap(left_const, right_const))
        std::swap(left_data, right_data);

    const size_t size = left.size();
    char * result_data = nullptr;

    if (left_const && right_const)
    {
        /// Constant folding: the value is calculated by the same loop, on a single row.
        MutableColumnPtr value;
        if (right_nullmap && (*right_nullmap)[0])
        {
            value = createVector(kernels.result, 0, result_data);
            value->insertDefault();
        }
        else
        {
            value = createVector(kernels.result, 1, result_data);
            kernels.vector_vector(left_data, right_data, result_data, 1, std::nullopt);
        }

        if (kernels.division_null_map && result_nullmap)
        {
            UInt8 is_null = 0;
            kernels.division_null_map(left_data, 0, right_data, 0, &is_null, 1);
            result_nullmap->resize_fill(size, is_null);
        }

        return ColumnConst::create(std::move(value), size);
    }

    MutableColumnPtr result = createVector(kernels.result, size, result_data);

    if (left_const)
    {
        if (kernels.constant_vector)
            kernels.constant_vector(left_data, right_data, result_data, size, right_nullmap);
        else
            runLoopWithConstant(
                kernels.vector_vector, true,
                left_data, left_const->getDataColumn().sizeOfValueIfFixed(), right_data, right.sizeOfValueIfFixed(),
                result_data, result->sizeOfValueIfFixed(), size, right_nullmap);
    }
    else if (right_const)
    {
        if (kernels.vector_constant)
            kernels.vector_constant(left_data, right_data, result_data, size, right_nullmap);
        else if (!(right_nullmap && (*right_nullmap)[0]))
        {
            /// The null map of a constant divisor has one value. If the divisor is NULL, there is nothing to calculate,
            /// as in the loop for a constant; otherwise the loop over two columns must not get the null map.
            runLoopWithConstant(
                kernels.vector_vector, false,
                right_data, right_const->getDataColumn().sizeOfValueIfFixed(), left_data, left.sizeOfValueIfFixed(),
                result_data, result->sizeOfValueIfFixed(), size, std::nullopt);
        }
    }
    else
        kernels.vector_vector(left_data, right_data, result_data, size, right_nullmap);

    if (kernels.division_null_map && result_nullmap)
    {
        result_nullmap->resize(size);
        kernels.division_null_map(left_data, left_const ? 0 : 1, right_data, right_const ? 0 : 1, result_nullmap->data(), size);
    }

    return result;
}

ColumnPtr executeNumericKernelsViaCommonType(
    const NumericKernels & kernels, TypeIndex result, const ColumnsWithTypeAndName & arguments, std::optional<NullMapView> right_nullmap, NullMap * result_nullmap)
{
    const DataTypePtr common_type = createNumberType(kernels.left);

    ColumnPtr res = executeNumericKernels(
        kernels, *castColumn(arguments[0], common_type), *castColumn(arguments[1], common_type), right_nullmap, result_nullmap);

    if (!res)
        return nullptr;

    if (kernels.result != result)
        res = castColumn({res, createNumberType(kernels.result), ""}, createNumberType(result));

    return res;
}

ssize_t getArithmeticDataTypeIndex(const IDataType & type)
{
    return findDataType(ArithmeticDataTypes{}, type);
}

ColumnPtr executeDecimalKernels(
    const DecimalKernels & kernels, const DecimalMixedLoops * mixed_loops,
    const IColumn & left_column, TypeIndex left, const IColumn & right_column, TypeIndex right,
    UInt32 result_scale, const void * scale_a, const void * scale_b,
    bool check_overflow, bool check_right_vector, std::optional<NullMapView> right_nullmap)
{
    const auto * left_const = typeid_cast<const ColumnConst *>(&left_column);
    const auto * right_const = typeid_cast<const ColumnConst *>(&right_column);

    const char * left_data = tryGetData(left_const ? left_const->getDataColumn() : left_column, left);
    const char * right_data = tryGetData(right_const ? right_const->getDataColumn() : right_column, right);

    if (!left_data || !right_data)
        return nullptr;

    const size_t size = left_column.size();
    const size_t native_size = getSizeOfInteger(getNativeType(kernels.result));

    const Converter convert_left = getConverter(left, kernels.result);
    const Converter convert_right = getConverter(right, kernels.result);

    const auto & loops = check_overflow ? kernels.with_overflow_check : kernels.without_overflow_check;

    /// A constant is converted once. The buffers are large enough for the widest native type.
    alignas(Int512) char left_constant[sizeof(Int512)];
    alignas(Int512) char right_constant[sizeof(Int512)];

    auto convert_constants = [&]
    {
        if (left_const && convert_left)
        {
            if (!convert_left(left_data, left_constant, 1, check_overflow, nullptr))
                throwOperandDoesNotFit(native_size);
            left_data = left_constant;
        }

        if (right_const && convert_right)
        {
            if (!convert_right(right_data, right_constant, 1, check_overflow, nullptr))
                throwOperandDoesNotFit(native_size);
            right_data = right_constant;
        }
    };

    char * result_data = nullptr;

    if (left_const && right_const)
    {
        /// Constant folding: the value is calculated by the same loop, on a single row.
        MutableColumnPtr value = createDecimal(kernels.result, 1, result_scale, result_data);

        /// A `NULL` divisor makes the result `NULL` whatever the operands are, so they are not narrowed
        /// (and cannot raise `DECIMAL_OVERFLOW`) in that case.
        if (right_nullmap && (*right_nullmap)[0])
        {
            memset(result_data, 0, native_size);
        }
        else
        {
            convert_constants();
            loops[static_cast<size_t>(OpCase::Vector)](left_data, right_data, result_data, 1, scale_a, scale_b, nullptr);
        }

        return ColumnConst::create(std::move(value), size);
    }

    MutableColumnPtr result = createDecimal(kernels.result, size, result_scale, result_data);

    const UInt8 * null_map = kernels.can_have_division_by_nullable && right_nullmap ? right_nullmap->data() : nullptr;

    /// Likewise, when every divisor row is `NULL`, the whole result is `NULL`, so the constant operand
    /// is not narrowed (and cannot raise `DECIMAL_OVERFLOW`).
    if (null_map && (left_const || right_const)
        && std::all_of(right_nullmap->begin(), right_nullmap->end(), [](UInt8 is_null) { return is_null != 0; }))
    {
        memset(result_data, 0, size * native_size);
        return result;
    }

    if (mixed_loops && !left_const && !right_const)
    {
        /// The loop reads both columns in their own types.
        const DecimalKernels::Loop loop = check_overflow ? mixed_loops->with_overflow_check : mixed_loops->without_overflow_check;
        loop(left_data, right_data, result_data, size, scale_a, scale_b, null_map);
        return result;
    }

    convert_constants();

    const OpCase op_case = left_const ? OpCase::LeftConstant : (right_const ? OpCase::RightConstant : OpCase::Vector);
    const DecimalKernels::Loop loop = loops[static_cast<size_t>(op_case)];

    const bool convert_left_vector = !left_const && convert_left;
    const bool convert_right_vector = !right_const && convert_right;

    if (!convert_left_vector && !convert_right_vector)
    {
        loop(left_data, right_data, result_data, size, scale_a, scale_b, null_map);
        return result;
    }

    /// An argument of another type is converted by blocks that fit into the CPU cache.
    static constexpr size_t block_size = 1024;

    const size_t buffer_rows = std::min(size, block_size);
    PODArray<Int512> buffers((2 * buffer_rows * native_size + sizeof(Int512) - 1) / sizeof(Int512));
    char * left_buffer = reinterpret_cast<char *>(buffers.data());
    char * right_buffer = left_buffer + buffer_rows * native_size;

    const size_t left_size = getSizeOfInteger(getNativeType(left));
    const size_t right_size = getSizeOfInteger(getNativeType(right));

    for (size_t offset = 0; offset < size; offset += block_size)
    {
        const size_t rows = std::min(block_size, size - offset);

        /// The null map of a constant divisor has a single row, and this row is not `NULL` here.
        const UInt8 * block_null_map = null_map && !right_const ? null_map + offset : null_map;
        const UInt8 * skip = right_const ? nullptr : block_null_map;

        /// The rows before the first operand that does not fit.
        size_t valid_rows = rows;

        const char * block_left = left_data;
        if (!left_const)
        {
            block_left += offset * left_size;
            if (convert_left)
            {
                valid_rows = std::min(valid_rows, convert_left(block_left, left_buffer, rows, check_overflow, skip));
                block_left = left_buffer;
            }
        }

        const char * block_right = right_data;
        if (!right_const)
        {
            block_right += offset * right_size;
            if (convert_right)
            {
                valid_rows = std::min(
                    valid_rows, convert_right(block_right, right_buffer, rows, check_overflow && check_right_vector, skip));
                block_right = right_buffer;
            }
        }

        loop(block_left, block_right, result_data + offset * native_size, valid_rows, scale_a, scale_b, block_null_map);

        if (valid_rows < rows)
            throwOperandDoesNotFit(native_size);
    }

    return result;
}

#if USE_EMBEDDED_COMPILER
llvm::Value * compileBinaryOperation(
    llvm::IRBuilderBase & builder, const ValuesWithType & arguments, const DataTypePtr & result_type,
    CompileBinaryOperation compile_operation, bool is_signed)
{
    auto & b = static_cast<llvm::IRBuilder<> &>(builder);
    auto * lval = nativeCast(b, arguments[0], result_type);
    auto * rval = nativeCast(b, arguments[1], result_type);
    return compile_operation(b, lval, rval, is_signed);
}
#endif

}

}
