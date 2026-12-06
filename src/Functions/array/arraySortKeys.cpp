#include <Functions/array/arraySortKeys.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <base/unaligned.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

enum class ValueKind : uint8_t
{
    None,
    Unsigned,
    Signed,
    Float,
};

/// The class of the column is checked, and not `IColumn::getDataType`,
/// because constant and sparse columns report the type of their values.
ValueKind getValueKind(const IColumn & column, size_t & value_size)
{
#define DISPATCH(COLUMN, KIND) \
    if (typeid_cast<const COLUMN *>(&column)) \
    { \
        value_size = sizeof(COLUMN::ValueType); \
        return ValueKind::KIND; \
    }

    DISPATCH(ColumnUInt8, Unsigned)
    DISPATCH(ColumnUInt16, Unsigned)
    DISPATCH(ColumnUInt32, Unsigned)
    DISPATCH(ColumnUInt64, Unsigned)
    DISPATCH(ColumnUInt128, Unsigned)
    DISPATCH(ColumnUInt256, Unsigned)
    DISPATCH(ColumnInt8, Signed)
    DISPATCH(ColumnInt16, Signed)
    DISPATCH(ColumnInt32, Signed)
    DISPATCH(ColumnInt64, Signed)
    DISPATCH(ColumnInt128, Signed)
    DISPATCH(ColumnInt256, Signed)
    DISPATCH(ColumnFloat32, Float)
    DISPATCH(ColumnFloat64, Float)
    DISPATCH(ColumnDecimal<Decimal32>, Signed)
    DISPATCH(ColumnDecimal<Decimal64>, Signed)
    DISPATCH(ColumnDecimal<Decimal128>, Signed)
    DISPATCH(ColumnDecimal<Decimal256>, Signed)
    DISPATCH(ColumnDateTime64, Signed)
#undef DISPATCH

    value_size = 0;
    return ValueKind::None;
}

/// Flipping the sign bit turns the order of signed integers into the order of unsigned integers,
/// and flipping all bits reverses the order: `mask` has the bits to flip.
template <typename Key>
void convertIntegersToKeys(const char * __restrict values, Key * __restrict keys, size_t size, Key mask)
{
    for (size_t i = 0; i < size; ++i)
        keys[i] = static_cast<Key>(unalignedLoad<Key>(values + i * sizeof(Key)) ^ mask);
}

template <typename Key>
void convertFloatsToKeys(const char * __restrict values, Key * __restrict keys, size_t size, bool ascending)
{
    constexpr Key sign = static_cast<Key>(Key(1) << (sizeof(Key) * 8 - 1));
    /// The bits of the infinity: all bits of the exponent, no bits of the mantissa.
    constexpr Key infinity = sizeof(Key) == 4 ? static_cast<Key>(0x7F800000ULL) : static_cast<Key>(0x7FF0000000000000ULL);
    const Key direction_mask = ascending ? Key(0) : static_cast<Key>(~Key(0));

    for (size_t i = 0; i < size; ++i)
    {
        Key bits = unalignedLoad<Key>(values + i * sizeof(Key));
        const Key magnitude = bits & static_cast<Key>(~sign);

        /// The negative zero is equal to the positive one.
        if (magnitude == 0)
            bits = 0;

        /// Positive numbers are ordered as their bits, and negative numbers in the reverse order of their bits.
        Key key = (bits & sign) ? static_cast<Key>(~bits) : static_cast<Key>(bits | sign);
        key ^= direction_mask;

        /// NaNs are equal to each other and go after every number in both directions.
        /// No number has the largest key: only the bits of a NaN are converted to it.
        keys[i] = magnitude > infinity ? static_cast<Key>(~Key(0)) : key;
    }
}

}

size_t getSortKeySize(const IColumn & column)
{
    size_t value_size = 0;
    getValueKind(column, value_size);
    return value_size;
}

template <typename Key>
const Key * getSortKeys(const IColumn & column, bool ascending, PaddedPODArray<Key> & holder)
{
    size_t value_size = 0;
    const ValueKind kind = getValueKind(column, value_size);
    if (value_size != sizeof(Key))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Sort keys of {} bytes requested for the column {}", sizeof(Key), column.getName());

    const std::string_view raw_data = column.getRawData();
    const char * values = raw_data.data();

    /// Unsigned integers in ascending order are the keys themselves.
    if (kind == ValueKind::Unsigned && ascending)
        return reinterpret_cast<const Key *>(values);

    const size_t size = column.size();
    holder.resize(size);
    Key * keys = holder.data();

    if (kind == ValueKind::Float)
    {
        if constexpr (sizeof(Key) == 4 || sizeof(Key) == 8)
            convertFloatsToKeys(values, keys, size, ascending);
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "No sort keys of {} bytes for floating point numbers", sizeof(Key));
    }
    else
    {
        Key mask{};
        if (kind == ValueKind::Signed)
            mask = static_cast<Key>(Key(1) << (sizeof(Key) * 8 - 1));
        if (!ascending)
            mask = static_cast<Key>(~mask);

        convertIntegersToKeys(values, keys, size, mask);
    }

    return keys;
}

template const UInt8 * getSortKeys<UInt8>(const IColumn &, bool, PaddedPODArray<UInt8> &);
template const UInt16 * getSortKeys<UInt16>(const IColumn &, bool, PaddedPODArray<UInt16> &);
template const UInt32 * getSortKeys<UInt32>(const IColumn &, bool, PaddedPODArray<UInt32> &);
template const UInt64 * getSortKeys<UInt64>(const IColumn &, bool, PaddedPODArray<UInt64> &);
template const UInt128 * getSortKeys<UInt128>(const IColumn &, bool, PaddedPODArray<UInt128> &);
template const UInt256 * getSortKeys<UInt256>(const IColumn &, bool, PaddedPODArray<UInt256> &);

}
