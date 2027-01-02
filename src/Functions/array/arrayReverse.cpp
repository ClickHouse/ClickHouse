#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{
class FunctionArrayReverse final : public IFunction
{
public:
    static constexpr auto name = "arrayReverse";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionArrayReverse>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName &) const override { return true; }
    [[nodiscard]] bool isInvolution(const ColumnsWithTypeAndName &) const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] String getSignatureString() const override { return "(Array(T)) -> Array(T)"; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t) const override;

private:
    template <typename T>
    static bool executeNumber(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data);

    static bool executeFixedString(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data);
    static bool executeString(const IColumn & src_data, ColumnArray::OffsetsView src_array_offsets, IColumn & res_data);
    static void executeData(const IColumn & src_data, ColumnArray::OffsetsView offsets, IColumn & res_data);
    static bool executeTuple(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data);
    static bool executeMap(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data);
    static bool executeArray(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data);
    static bool executeGeneric(const IColumn & src_data, ColumnArray::OffsetsView src_array_offsets, IColumn & res_data);
};
}

ColumnPtr FunctionArrayReverse::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t) const
{
    const ColumnArray * array = checkAndGetColumn<ColumnArray>(arguments[0].column.get());
    if (!array)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
            arguments[0].column->getName(), getName());

    auto res_ptr = array->cloneEmpty();
    ColumnArray & res = assert_cast<ColumnArray &>(*res_ptr);
    res.getOffsetsPtr() = array->getOffsetsPtr();

    const IColumn & src_data = array->getData();
    ColumnArray::OffsetsView offsets = array->getOffsets();

    IColumn & res_data = res.getData();

    executeData(src_data, offsets, res_data);
    return res_ptr;
}


/// Reverses each array of `src_data` into the empty `res_data`. Tuples, maps and arrays of arrays are reversed
/// recursively, so that their elements also go through the typed kernels and nested arrays are copied by ranges.
void FunctionArrayReverse::executeData(const IColumn & src_data, ColumnArray::OffsetsView offsets, IColumn & res_data)
{
    const ColumnNullable * src_nullable_col = typeid_cast<const ColumnNullable *>(&src_data);
    ColumnNullable * res_nullable_col = typeid_cast<ColumnNullable *>(&res_data);

    const IColumn * src_inner_col = src_nullable_col ? &src_nullable_col->getNestedColumn() : &src_data;
    const ColumnUInt8 * src_null_map = src_nullable_col ? src_nullable_col->tryGetNullMapColumn() : nullptr;
    IColumn * res_inner_col = &res_data;
    if (res_nullable_col)
        res_inner_col = src_null_map ? &res_nullable_col->getNestedColumn() : &res_nullable_col->getNestedColumnNoMaterialize();

    false // NOLINT
        || executeNumber<UInt8>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<UInt16>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<UInt32>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<UInt64>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<UInt128>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<UInt256>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Int8>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Int16>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Int32>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Int64>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Int128>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Int256>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Float32>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Float64>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Decimal32>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Decimal64>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Decimal128>(*src_inner_col, offsets, *res_inner_col)
        || executeNumber<Decimal256>(*src_inner_col, offsets, *res_inner_col)
        || executeString(*src_inner_col, offsets, *res_inner_col)
        || executeFixedString(*src_inner_col, offsets, *res_inner_col)
        || executeTuple(*src_inner_col, offsets, *res_inner_col)
        || executeMap(*src_inner_col, offsets, *res_inner_col)
        || executeArray(*src_inner_col, offsets, *res_inner_col)
        || executeGeneric(*src_inner_col, offsets, *res_inner_col);

    chassert(bool(src_nullable_col) == bool(res_nullable_col));

    if (src_null_map)
        if (!executeNumber<UInt8>(*src_null_map, offsets, res_nullable_col->getNullMapColumn()))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of null map of the first argument of function {}",
                src_null_map->getName(), name);
}


bool FunctionArrayReverse::executeTuple(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data)
{
    const auto * src_tuple = typeid_cast<const ColumnTuple *>(&src_data);
    if (!src_tuple || src_tuple->tupleSize() == 0)
        return false;

    auto & res_tuple = assert_cast<ColumnTuple &>(res_data);
    for (size_t i = 0; i < src_tuple->tupleSize(); ++i)
        executeData(src_tuple->getColumn(i), src_offsets, res_tuple.getColumn(i));
    return true;
}

bool FunctionArrayReverse::executeMap(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data)
{
    const auto * src_map = typeid_cast<const ColumnMap *>(&src_data);
    if (!src_map)
        return false;

    executeData(src_map->getNestedColumn(), src_offsets, assert_cast<ColumnMap &>(res_data).getNestedColumn());
    return true;
}

/// Arrays of arrays: copy each nested array by its range instead of element by element.
bool FunctionArrayReverse::executeArray(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data)
{
    const auto * src_array = typeid_cast<const ColumnArray *>(&src_data);
    if (!src_array)
        return false;

    const auto & src_nested_offsets = src_array->getOffsets();
    const auto & src_nested = src_array->getData();
    auto & res_array = assert_cast<ColumnArray &>(res_data);
    auto & res_nested_offsets = res_array.getOffsets();
    auto & res_nested = res_array.getData();

    /// The result is empty and gets as many nested arrays as the source has.
    /// Not `reserve` for the values: for nested arrays it reserves as many values as there are arrays, even if they are empty.
    /// `prepareForSquashing` reserves every descendant by the size of the corresponding source column.
    chassert(res_nested_offsets.empty());
    res_nested_offsets.resize(src_nested_offsets.size());
    res_nested.prepareForSquashing({src_array->getDataPtr()}, 1);

    ColumnArray::Offset * const res_nested_offsets_data = res_nested_offsets.data();

    ColumnArray::Offset src_prev_offset = 0;
    for (const auto src_offset : src_offsets)
    {
        /// The nested arrays of one array take the same range of values in the source and in the result. A nested array
        /// that begins `n` values after the beginning of this range in the source ends `n` values before its end in the
        /// result, so its offset in the result is the sum of both ends of the range minus its beginning in the source.
        ///
        /// This way the offset is known before the call of `insertRangeFrom`, and nothing computed from the offsets read
        /// for one nested array is needed after its call. What is needed after the call sits in registers that the callee
        /// saves and restores, some of them as one pair. If the size of the nested array stayed there (to be added to the
        /// last offset of the result after the call) in one pair with the position in the source offsets, the position
        /// for the next nested array would wait for the reads of this one (`array_reverse_generic`).
        const ColumnArray::Offset range_ends_sum
            = src_nested_offsets[ssize_t(src_prev_offset) - 1] + src_nested_offsets[ssize_t(src_offset) - 1];
        ColumnArray::Offset * res_nested_offset = res_nested_offsets_data + src_prev_offset;

        for (ssize_t i = ssize_t(src_offset) - 1; i >= ssize_t(src_prev_offset); --i)
        {
            const size_t nested_offset = src_nested_offsets[i - 1];
            const size_t nested_size = src_nested_offsets[i] - nested_offset;
            *res_nested_offset = range_ends_sum - nested_offset;
            ++res_nested_offset;
            res_nested.insertRangeFrom(src_nested, nested_offset, nested_size);
        }
        src_prev_offset = src_offset;
    }
    return true;
}

bool FunctionArrayReverse::executeGeneric(const IColumn & src_data, ColumnArray::OffsetsView src_array_offsets, IColumn & res_data)
{
    size_t size = src_array_offsets.size();
    res_data.reserve(src_data.size());

    ColumnArray::Offset src_prev_offset = 0;
    for (size_t i = 0; i < size; ++i)
    {
        ssize_t src_index = static_cast<ssize_t>(src_array_offsets[i]) - 1;

        while (src_index >= static_cast<ssize_t>(src_prev_offset))
        {
            res_data.insertFrom(src_data, src_index);
            --src_index;
        }

        src_prev_offset = src_array_offsets[i];
    }

    return true;
}

template <typename T>
bool FunctionArrayReverse::executeNumber(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data)
{
    using ColVecType = ColumnVectorOrDecimal<T>;

    if (const ColVecType * src_data_concrete = checkAndGetColumn<ColVecType>(&src_data))
    {
        PaddedSpan<const T> src_vec = src_data_concrete->getData();
        PaddedPODArray<T> & res_vec = typeid_cast<ColVecType &>(res_data).getData();
        res_vec.resize(src_data.size());

        size_t size = src_offsets.size();
        ColumnArray::Offset src_prev_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            const auto * src = &src_vec[src_prev_offset];
            const auto * src_end = &src_vec[src_offsets[i]];

            if (src == src_end)
                continue;

            auto * dst = &res_vec[src_offsets[i] - 1];

            while (src < src_end)
            {
                *dst = *src;
                ++src;
                --dst;
            }

            src_prev_offset = src_offsets[i];
        }

        return true;
    }
    return false;
}

bool FunctionArrayReverse::executeFixedString(const IColumn & src_data, ColumnArray::OffsetsView src_offsets, IColumn & res_data)
{
    if (const ColumnFixedString * src_data_concrete = checkAndGetColumn<ColumnFixedString>(&src_data))
    {
        const size_t n = src_data_concrete->getN();
        ColumnFixedString::CharsView src_data_chars = src_data_concrete->getChars();
        ColumnFixedString::Chars & res_chars = typeid_cast<ColumnFixedString &>(res_data).getChars();
        size_t size = src_offsets.size();
        res_chars.resize(src_data_chars.size());

        ColumnArray::Offset src_prev_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            const UInt8 * src = &src_data_chars[src_prev_offset * n];
            const UInt8 * src_end = &src_data_chars[src_offsets[i] * n];

            if (src == src_end)
                continue;

            UInt8 * dst = &res_chars[src_offsets[i] * n - n];

            while (src < src_end)
            {
                /// NOTE: memcpySmallAllowReadWriteOverflow15 doesn't work correctly here.
                memcpy(dst, src, n);
                src += n;
                dst -= n;
            }

            src_prev_offset = src_offsets[i];
        }
        return true;
    }
    return false;
}

bool FunctionArrayReverse::executeString(const IColumn & src_data, ColumnArray::OffsetsView src_array_offsets, IColumn & res_data)
{
    if (const ColumnString * src_data_concrete = checkAndGetColumn<ColumnString>(&src_data))
    {
        ColumnString::OffsetsView src_string_offsets = src_data_concrete->getOffsets();
        ColumnString::Offsets & res_string_offsets = typeid_cast<ColumnString &>(res_data).getOffsets();

        ColumnString::CharsView src_data_chars = src_data_concrete->getChars();
        ColumnString::Chars & res_chars = typeid_cast<ColumnString &>(res_data).getChars();

        size_t size = src_array_offsets.size();
        res_string_offsets.resize(src_string_offsets.size());
        res_chars.resize(src_data_chars.size());

        ColumnArray::Offset src_array_prev_offset = 0;
        ColumnString::Offset res_string_prev_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            if (src_array_offsets[i] != src_array_prev_offset)
            {
                size_t array_size = src_array_offsets[i] - src_array_prev_offset;

                for (size_t j = 0; j < array_size; ++j)
                {
                    size_t j_reversed = array_size - j - 1;

                    auto src_pos = src_string_offsets[static_cast<ssize_t>(src_array_prev_offset + j_reversed) - 1];
                    size_t string_size = src_string_offsets[src_array_prev_offset + j_reversed] - src_pos;

                    memcpySmallAllowReadWriteOverflow15(&res_chars[res_string_prev_offset], &src_data_chars[src_pos], string_size);

                    res_string_prev_offset += string_size;
                    res_string_offsets[src_array_prev_offset + j] = res_string_prev_offset;
                }
            }

            src_array_prev_offset = src_array_offsets[i];
        }

        return true;
    }
    return false;
}


REGISTER_FUNCTION(ArrayReverse)
{
    FunctionDocumentation::Description description = R"(
Reverses the order of elements of a given array.

<Note>
Function `reverse(arr)` performs the same functionality but works on other data-types
in addition to Arrays.
</Note>
)";
    FunctionDocumentation::Syntax syntax = "arrayReverse(arr)";
    FunctionDocumentation::Arguments arguments = {
        {"arr", "The array to reverse.", {"Array(T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns an array of the same size as the original array containing the elements in reverse order", {"Array(T)"}};
    FunctionDocumentation::Examples examples = {{"Usage example", "SELECT arrayReverse([1, 2, 3])", "[3,2,1]"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayReverse>(documentation);
}

}
