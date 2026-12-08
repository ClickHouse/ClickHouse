#include <Interpreters/OrderValueMapping.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <base/defines.h>
#include <base/unaligned.h>
#include <Common/PODArray.h>
#include <Common/RadixSort.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <string_view>
#include <type_traits>

namespace DB
{

namespace
{

/// Maps the integers of type `T` at `data` to unsigned numbers in the sort order. Sign extension keeps the
/// order of signed values, and `mask` flips the sign bit for signed values and all bits for a descending
/// order. Example: the ascending `Int8` values -1 and 1 become 0x7FFF'FFFF'FFFF'FFFF and
/// 0x8000'0000'0000'0001.
template <typename T>
void mapIntegers(const char * data, size_t num_rows, UInt64 mask, UInt64 * out)
{
    using Extended = std::conditional_t<std::is_signed_v<T>, Int64, UInt64>;
    for (size_t row = 0; row < num_rows; ++row)
        out[row] = static_cast<UInt64>(static_cast<Extended>(unalignedLoad<T>(data + row * sizeof(T)))) ^ mask;
}

template <typename Signed, typename Unsigned>
void mapIntegersOfSize(bool is_signed, const char * data, size_t num_rows, UInt64 mask, UInt64 * out)
{
    if (is_signed)
        mapIntegers<Signed>(data, num_rows, mask, out);
    else
        mapIntegers<Unsigned>(data, num_rows, mask, out);
}

/// Maps floats to unsigned numbers in the sort order with `RadixSortFloatTransform`. `-0.` sorts as `0.`, so
/// it maps as `0.`, and a NaN sorts before or after all values, so it maps to `nan_value`, which no other
/// value reaches. Example: the ascending `Float32` values -1, 0 and 1 become 0x407F'FFFF, 0x8000'0000 and
/// 0xBF80'0000.
template <typename T>
void mapFloats(const char * data, size_t num_rows, UInt64 mask, UInt64 nan_value, UInt64 * out)
{
    using Bits = std::conditional_t<sizeof(T) == sizeof(UInt32), UInt32, UInt64>;
    for (size_t row = 0; row < num_rows; ++row)
    {
        T value = unalignedLoad<T>(data + row * sizeof(T));
        if (std::isnan(value))
        {
            out[row] = nan_value;
            continue;
        }
        if (value == 0)
            value = 0;
        out[row] = static_cast<UInt64>(RadixSortFloatTransform<Bits>::forward(std::bit_cast<Bits>(value))) ^ mask;
    }
}

/// Maps integers of 16 or 32 bytes to their top 8 bytes, which keep the order but tie for values that
/// differ only below them. `mask` flips the sign bit for signed values, as for smaller integers. The top
/// 8 bytes of a `wide::integer` come last in memory on little-endian machines and first on big-endian ones.
void mapWideIntegers(const char * data, size_t size, size_t num_rows, UInt64 mask, UInt64 * out)
{
    size_t top_offset = 0;
    if constexpr (std::endian::native == std::endian::little)
        top_offset = size - sizeof(UInt64);
    for (size_t row = 0; row < num_rows; ++row)
        out[row] = unalignedLoad<UInt64>(data + row * size + top_offset) ^ mask;
}

/// The first 8 bytes of a string as a big-endian number, with zeros after a shorter string. A string that
/// sorts before another never has a larger prefix, and the strings that share a prefix tie.
UInt64 stringPrefix(std::string_view value)
{
    UInt64 prefix = 0;
    memcpy(&prefix, value.data(), std::min(value.size(), sizeof(prefix)));
    if constexpr (std::endian::native == std::endian::little)
        prefix = std::byteswap(prefix);
    return prefix;
}

}

std::optional<OrderValueMapping> OrderValueMapping::tryCreate(const IDataType & type, const SortColumnDescription & sort_column)
{
    if (sort_column.collator)
        return {};

    OrderValueMapping mapping;
    const IDataType * nested = &type;
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(nested))
    {
        mapping.low_cardinality = true;
        nested = low_cardinality_type->getDictionaryType().get();
    }
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(nested))
    {
        mapping.nullable = true;
        mapping.lossy = true;
        nested = nullable_type->getNestedType().get();
    }

    const WhichDataType which(*nested);
    if (which.isFloat32() || which.isFloat64())
    {
        mapping.kind = Kind::Float;
        mapping.size = nested->getSizeOfValueInMemory();
    }
    else if (which.isString() || which.isFixedString())
    {
        mapping.kind = Kind::StringPrefix;
        mapping.lossy = true;
    }
    else if (nested->isValueRepresentedByInteger() || which.isDecimal() || which.isDateTime64() || which.isTime64())
    {
        mapping.size = nested->getSizeOfValueInMemory();
        mapping.is_signed = !nested->isValueRepresentedByUnsignedInteger();
        if (mapping.size == 1 || mapping.size == 2 || mapping.size == 4 || mapping.size == 8)
        {
            mapping.kind = Kind::Integer;
        }
        else if (which.isInt128() || which.isUInt128() || which.isInt256() || which.isUInt256() || which.isDecimal128()
                 || which.isDecimal256())
        {
            mapping.kind = Kind::WideInteger;
            mapping.lossy = true;
        }
        else
            return {};
    }
    else
        return {};

    mapping.mask = (mapping.is_signed ? UInt64{1} << 63 : 0) ^ (sort_column.direction < 0 ? ~UInt64{0} : 0);
    /// A NULL and a NaN go after all values when their direction hint and the direction agree.
    mapping.null_value = sort_column.nulls_direction * sort_column.direction > 0 ? ~UInt64{0} : 0;
    return mapping;
}

void OrderValueMapping::map(const IColumn & column, size_t num_rows, UInt64 * out) const
{
    if (!low_cardinality)
    {
        mapWithNulls(column, num_rows, out);
        return;
    }

    /// A `LowCardinality` column maps the values of its dictionary once, and every row by its index.
    const auto & low_cardinality_column = assert_cast<const ColumnLowCardinality &>(column);
    const auto & dictionary = *low_cardinality_column.getDictionary().getNestedColumn();
    PaddedPODArray<UInt64> dictionary_values(dictionary.size());
    mapWithNulls(dictionary, dictionary.size(), dictionary_values.data());
    low_cardinality_column.callWithIndexes(
        [&](const auto & indexes)
        {
            for (size_t row = 0; row < num_rows; ++row)
                out[row] = dictionary_values[indexes[row]];
        });
}

void OrderValueMapping::mapWithNulls(const IColumn & column, size_t num_rows, UInt64 * out) const
{
    if (!nullable)
    {
        mapNested(column, num_rows, out);
        return;
    }

    const auto & nullable_column = assert_cast<const ColumnNullable &>(column);
    mapNested(nullable_column.getNestedColumn(), num_rows, out);
    const auto & null_map = nullable_column.getNullMapData();
    for (size_t row = 0; row < num_rows; ++row)
        if (null_map[row])
            out[row] = null_value;
}

void OrderValueMapping::mapNested(const IColumn & column, size_t num_rows, UInt64 * out) const
{
    switch (kind)
    {
        case Kind::Integer:
        {
            const char * data = column.getRawData().data();
            switch (size)
            {
                case 1:
                    mapIntegersOfSize<Int8, UInt8>(is_signed, data, num_rows, mask, out);
                    return;
                case 2:
                    mapIntegersOfSize<Int16, UInt16>(is_signed, data, num_rows, mask, out);
                    return;
                case 4:
                    mapIntegersOfSize<Int32, UInt32>(is_signed, data, num_rows, mask, out);
                    return;
                case 8:
                    mapIntegersOfSize<Int64, UInt64>(is_signed, data, num_rows, mask, out);
                    return;
                default:
                    UNREACHABLE();
            }
        }
        case Kind::Float:
        {
            const char * data = column.getRawData().data();
            if (size == sizeof(Float32))
                mapFloats<Float32>(data, num_rows, mask, null_value, out);
            else
                mapFloats<Float64>(data, num_rows, mask, null_value, out);
            return;
        }
        case Kind::WideInteger:
        {
            const char * data = column.getRawData().data();
            mapWideIntegers(data, size, num_rows, mask, out);
            return;
        }
        case Kind::StringPrefix:
        {
            if (const auto * fixed_strings = typeid_cast<const ColumnFixedString *>(&column))
            {
                for (size_t row = 0; row < num_rows; ++row)
                    out[row] = stringPrefix(fixed_strings->getDataAt(row)) ^ mask;
                return;
            }
            const auto & strings = assert_cast<const ColumnString &>(column);
            for (size_t row = 0; row < num_rows; ++row)
                out[row] = stringPrefix(strings.getDataAt(row)) ^ mask;
            return;
        }
    }
}

}
