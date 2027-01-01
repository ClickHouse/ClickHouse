#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>

#include <cstring>

#include <Common/HashTable/HashTable.h>

#include <DataTypes/DataTypesNumber.h>

#include <Functions/FunctionFactory.h>
#include <Functions/array/FunctionArrayMapped.h>


namespace DB
{
/// arrayCompact(['a', 'a', 'b', 'b', 'a']) = ['a', 'b', 'a'] - compact arrays
namespace ErrorCodes
{
}

struct ArrayCompactImpl
{
    /// Documentation-only — removes consecutive duplicates (compared by the
    /// lambda's value, or by the array's values when called without a
    /// lambda); preserves the element type of the source array.
    static constexpr auto signature =
        "(Function((Any, ...), Any), Array(T : Any), ...) -> Array(T)"
        " OR (Array(T : Any)) -> Array(T)";

    static bool needBoolean() { return false; }
    static bool needExpression() { return false; }
    static bool needOneArray() { return false; }

    static DataTypePtr getReturnType(const DataTypePtr & , const DataTypePtr & array_element)
    {
        return make_intrusive<DataTypeArray>(array_element);
    }

    template <typename T>
    static bool executeType(const ColumnPtr & mapped, const ColumnArray & array, ColumnPtr & res_ptr)
    {
        using ColVecType = ColumnVectorOrDecimal<T>;

        const ColVecType * check_values_column = checkAndGetColumn<ColVecType>(mapped.get());
        const ColVecType * src_values_column = checkAndGetColumn<ColVecType>(&array.getData());

        if (!src_values_column || !check_values_column)
            return false;

        IColumn::OffsetsView src_offsets = array.getOffsets();

        const auto & src_values = src_values_column->getData();
        const auto & check_values = check_values_column->getData();
        typename ColVecType::MutablePtr res_values_column;
        if constexpr (is_decimal<T>)
            res_values_column = ColVecType::create(src_values.size(), src_values_column->getScale());
        else
            res_values_column = ColVecType::create(src_values.size());

        typename ColVecType::Container & res_values = res_values_column->getData();

        size_t src_offsets_size = src_offsets.size();
        auto res_offsets_column = ColumnArray::ColumnOffsets::create(src_offsets_size);
        IColumn::Offsets & res_offsets = res_offsets_column->getData();

        size_t res_pos = 0;
        size_t src_pos = 0;

        for (size_t i = 0; i < src_offsets_size; ++i)
        {
            auto src_offset = src_offsets[i];

            /// If array is not empty.
            if (src_pos < src_offset)
            {
                /// Insert first element unconditionally.
                res_values[res_pos] = src_values[src_pos];

                /// For the rest of elements, insert if the element is different from the previous.
                ++src_pos;
                ++res_pos;
                for (; src_pos < src_offset; ++src_pos)
                {
                    if (!bitEquals(check_values[src_pos], check_values[src_pos - 1]))
                    {
                        res_values[res_pos] = src_values[src_pos];
                        ++res_pos;
                    }
                }
            }
            res_offsets[i] = res_pos;
        }
        res_values.resize(res_pos);

        res_ptr = ColumnArray::create(std::move(res_values_column), std::move(res_offsets_column));
        return true;
    }

    /// `Nullable` of values of a fixed size whose equality is the equality of their bytes, compared by their width. Not for
    /// floating point types: their `compareAt` in the generic path treats zeros and NaNs as equal.
    template <size_t width>
    static void executeNullableFixedWidth(const ColumnNullable & check_nullable_column, const ColumnArray & array, ColumnPtr & res_ptr)
    {
        /// Zeros if the column has no null map.
        const UInt8 * null_map = check_nullable_column.getNullMapRawDataOrZeros();
        const char * check_values = check_nullable_column.getNestedColumn().getRawData().data();
        IColumn::OffsetsView src_offsets = array.getOffsets();

        IColumn::Filter keep(check_nullable_column.size());

        size_t src_offsets_size = src_offsets.size();
        auto res_offsets_column = ColumnArray::ColumnOffsets::create(src_offsets_size);
        IColumn::Offsets & res_offsets = res_offsets_column->getData();

        size_t res_pos = 0;
        size_t src_pos = 0;

        for (size_t i = 0; i < src_offsets_size; ++i)
        {
            auto src_offset = src_offsets[i];

            if (src_pos < src_offset)
            {
                keep[src_pos] = 1;
                ++src_pos;
                ++res_pos;
                for (; src_pos < src_offset; ++src_pos)
                {
                    const bool is_null = null_map[src_pos] != 0;
                    const bool equal = is_null == (null_map[src_pos - 1] != 0)
                        && (is_null || memcmp(check_values + src_pos * width, check_values + (src_pos - 1) * width, width) == 0);
                    keep[src_pos] = !equal;
                    res_pos += !equal;
                }
            }
            res_offsets[i] = res_pos;
        }

        res_ptr = ColumnArray::create(array.getData().filter(keep, res_pos), std::move(res_offsets_column));
    }

    static bool executeNullableFixed(const ColumnPtr & mapped, const ColumnArray & array, ColumnPtr & res_ptr)
    {
        const auto * check_nullable_column = checkAndGetColumn<ColumnNullable>(mapped.get());
        if (!check_nullable_column)
            return false;

        const IColumn & nested = check_nullable_column->getNestedColumn();
        if (!nested.isFixedAndContiguous() || typeid_cast<const ColumnFloat32 *>(&nested) || typeid_cast<const ColumnFloat64 *>(&nested)
            || typeid_cast<const ColumnBFloat16 *>(&nested))
            return false;

        switch (nested.sizeOfValueIfFixed())
        {
            case 1: executeNullableFixedWidth<1>(*check_nullable_column, array, res_ptr); return true;
            case 2: executeNullableFixedWidth<2>(*check_nullable_column, array, res_ptr); return true;
            case 4: executeNullableFixedWidth<4>(*check_nullable_column, array, res_ptr); return true;
            case 8: executeNullableFixedWidth<8>(*check_nullable_column, array, res_ptr); return true;
            case 16: executeNullableFixedWidth<16>(*check_nullable_column, array, res_ptr); return true;
            case 32: executeNullableFixedWidth<32>(*check_nullable_column, array, res_ptr); return true;
            case 64: executeNullableFixedWidth<64>(*check_nullable_column, array, res_ptr); return true;
            default: return false;
        }
    }

    static void executeGeneric(const ColumnPtr & mapped, const ColumnArray & array, ColumnPtr & res_ptr)
    {
        IColumn::OffsetsView src_offsets = array.getOffsets();

        const auto & src_values = array.getData();
        auto res_values_column = src_values.cloneEmpty();
        res_values_column->reserve(src_values.size());

        size_t src_offsets_size = src_offsets.size();
        auto res_offsets_column = ColumnArray::ColumnOffsets::create(src_offsets_size);
        IColumn::Offsets & res_offsets = res_offsets_column->getData();

        /// For `Nullable`, compare the NULLs here and the other values in the nested column,
        /// so the null map is read once instead of on every comparison.
        const auto * mapped_nullable = typeid_cast<const ColumnNullable *>(mapped.get());
        const IColumn & mapped_values = mapped_nullable ? mapped_nullable->getNestedColumn() : *mapped;
        std::optional<NullMapView> mapped_null_map = mapped_nullable ? mapped_nullable->tryGetNullMapData() : std::nullopt;

        auto is_different = [&](size_t lhs, size_t rhs)
        {
            if (mapped_null_map)
            {
                bool lhs_is_null = (*mapped_null_map)[lhs];
                bool rhs_is_null = (*mapped_null_map)[rhs];
                if (lhs_is_null || rhs_is_null)
                    return lhs_is_null != rhs_is_null;
            }
            return mapped_values.compareAt(lhs, rhs, mapped_values, 1) != 0;
        };

        size_t res_pos = 0;
        size_t src_pos = 0;

        for (size_t i = 0; i < src_offsets_size; ++i)
        {
            auto src_offset = src_offsets[i];

            /// If array is not empty.
            if (src_pos < src_offset)
            {
                /// Insert first element unconditionally.
                res_values_column->insertFrom(src_values, src_pos);

                /// For the rest of elements, insert if the element is different from the previous.
                ++src_pos;
                ++res_pos;
                for (; src_pos < src_offset; ++src_pos)
                {
                    if (is_different(src_pos - 1, src_pos))
                    {
                        res_values_column->insertFrom(src_values, src_pos);
                        ++res_pos;
                    }
                }
            }
            res_offsets[i] = res_pos;
        }

        res_ptr = ColumnArray::create(std::move(res_values_column), std::move(res_offsets_column));
    }

    static ColumnPtr execute(const ColumnArray & array, ColumnPtr mapped)
    {
        ColumnPtr res;

        mapped = mapped->convertToFullColumnIfConst();
        if (!(executeType< UInt8 >(mapped, array, res) ||
            executeType< UInt16>(mapped, array, res) ||
            executeType< UInt32>(mapped, array, res) ||
            executeType< UInt64>(mapped, array, res) ||
            executeType<UInt128>(mapped, array, res) ||
            executeType<UInt256>(mapped, array, res) ||
            executeType< Int8  >(mapped, array, res) ||
            executeType< Int16 >(mapped, array, res) ||
            executeType< Int32 >(mapped, array, res) ||
            executeType< Int64 >(mapped, array, res) ||
            executeType< Int128>(mapped, array, res) ||
            executeType< Int256>(mapped, array, res) ||
            executeType<Float32>(mapped, array, res) ||
            executeType<Float64>(mapped, array, res) ||
            executeType<Decimal32>(mapped, array, res) ||
            executeType<Decimal64>(mapped, array, res) ||
            executeType<Decimal128>(mapped, array, res) ||
            executeType<Decimal256>(mapped, array, res) ||
            executeType<Decimal512>(mapped, array, res) ||
            executeNullableFixed(mapped, array, res)))
        {
            executeGeneric(mapped, array, res);
        }
        return res;
    }
};

struct NameArrayCompact { static constexpr auto name = "arrayCompact"; };
using FunctionArrayCompact = FunctionArrayMapped<ArrayCompactImpl, NameArrayCompact>;

REGISTER_FUNCTION(ArrayCompact)
{
    FunctionDocumentation::Description description = "Removes consecutive duplicate elements from an array, including `null` values. The order of values in the resulting array is determined by the order in the source array.";
    FunctionDocumentation::Syntax syntax = "arrayCompact(arr)";
    FunctionDocumentation::Arguments arguments = {
        {"arr", "An array to remove duplicates from.", {"Array(T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns an array without duplicate values", {"Array(T)"}};
    FunctionDocumentation::Examples examples = {{"Usage example", "SELECT arrayCompact([1, 1, nan, nan, 2, 3, 3, 3]);", "[1,nan,2,3]"}};
    FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayCompact>(documentation);
}

}
