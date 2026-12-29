#include <Interpreters/HashJoin/PackedIntegerJoinKeys.h>

#include <Columns/ColumnsNumber.h>
#include <Functions/castTypeToEither.h>
#include <Common/Exception.h>
#include <Common/findExtreme.h>
#include <base/sanitizer_defs.h>

#include <algorithm>
#include <bit>
#include <type_traits>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace
{

/// `out_of_range` has the top bit set, which no packed key has.
constexpr size_t max_packed_bits = 63;

template <typename F>
bool castToIntegerColumn(const IColumn * column, F && f)
{
    return castTypeToEither<ColumnUInt8, ColumnUInt16, ColumnUInt32, ColumnUInt64, ColumnInt8, ColumnInt16, ColumnInt32, ColumnInt64>(
        column, std::forward<F>(f));
}

size_t bitsOfOffsets(const JoinKeyValueRange & range)
{
    return range.empty() ? 0 : std::bit_width(range.max - range.min);
}

/// No branch in the loop, so that it is vectorized. A value below the minimum wraps around to an offset above `span`.
template <typename T>
NO_SANITIZE_UNSIGNED_OVERFLOW void
packColumn(const T * __restrict values, size_t rows, UInt64 min_value, UInt64 span, size_t shift, bool first, UInt64 * __restrict packed)
{
    using U = std::make_unsigned_t<T>;
    const auto min = static_cast<U>(min_value);
    const auto max_offset = static_cast<U>(span);

    auto pack_value = [&](T value) NO_SANITIZE_UNSIGNED_OVERFLOW ALWAYS_INLINE
    {
        const auto offset = static_cast<U>(static_cast<U>(value) - min);
        return (static_cast<UInt64>(offset) << shift) | (UInt64{0} - static_cast<UInt64>(offset > max_offset));
    };

    if (first)
    {
        for (size_t i = 0; i < rows; ++i)
            packed[i] = pack_value(values[i]);
    }
    else
    {
        for (size_t i = 0; i < rows; ++i)
            packed[i] |= pack_value(values[i]);
    }
}

}

void JoinKeyValueRange::merge(const JoinKeyValueRange & other)
{
    if (other.empty())
        return;
    min = std::min(min, other.min);
    max = std::max(max, other.max);
    sign_bit = other.sign_bit;
    width = other.width;
}

bool updateJoinKeyValueRanges(const ColumnRawPtrs & key_columns, std::optional<NullMapView> null_map, std::span<JoinKeyValueRange> ranges)
{
    chassert(key_columns.size() == ranges.size());
    size_t bits = 0;
    for (size_t position = 0; position < key_columns.size(); ++position)
    {
        auto & range = ranges[position];
        const bool is_integer = castToIntegerColumn(
            key_columns[position],
            [&]<typename T>(const ColumnVector<T> & column)
            {
                const T * values = column.getData().data();
                const size_t rows = column.size();
                const auto min = null_map ? findExtremeMinNotNull(values, null_map->data(), 0, rows) : findExtremeMin(values, 0, rows);
                if (!min)
                    return true;
                const auto max = null_map ? findExtremeMaxNotNull(values, null_map->data(), 0, rows) : findExtremeMax(values, 0, rows);
                const UInt64 sign_bit = std::is_signed_v<T> ? UInt64{1} << 63 : 0;
                range.merge(
                    {.min = static_cast<UInt64>(*min) ^ sign_bit,
                     .max = static_cast<UInt64>(*max) ^ sign_bit,
                     .sign_bit = sign_bit,
                     .width = sizeof(T)});
                return true;
            });
        if (!is_integer)
            return false;
        bits += bitsOfOffsets(range);
    }
    return bits <= max_packed_bits;
}

std::optional<PackedIntegerJoinKeys> PackedIntegerJoinKeys::tryCreate(std::span<const JoinKeyValueRange> ranges)
{
    PackedIntegerJoinKeys res;
    res.keys.reserve(ranges.size());
    for (const auto & range : ranges)
    {
        const size_t bits = bitsOfOffsets(range);
        if (range.empty() || res.total_bits + bits > max_packed_bits)
            return {};
        res.keys.push_back(
            {.min_value = range.min ^ range.sign_bit,
             .span = range.max - range.min,
             .offset_mask = (UInt64{1} << bits) - 1,
             .value_mask = std::numeric_limits<UInt64>::max() >> (64 - 8 * range.width),
             .shift = res.total_bits});
        res.total_bits += bits;
    }
    return res;
}

ColumnPtr PackedIntegerJoinKeys::pack(const ColumnRawPtrs & key_columns) const
{
    if (key_columns.size() != keys.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot pack {} join key columns with the ranges of {}", key_columns.size(), keys.size());

    const size_t rows = key_columns.front()->size();
    auto packed = ColumnUInt64::create(rows);
    UInt64 * packed_data = packed->getData().data();
    for (size_t position = 0; position < keys.size(); ++position)
    {
        const auto & key = keys[position];
        const bool is_integer = castToIntegerColumn(
            key_columns[position],
            [&]<typename T>(const ColumnVector<T> & column)
            {
                packColumn(column.getData().data(), rows, key.min_value, key.span, key.shift, position == 0, packed_data);
                return true;
            });
        if (!is_integer)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot pack a join key column of type {}", key_columns[position]->getName());
    }
    return packed;
}

NO_SANITIZE_UNSIGNED_OVERFLOW
UInt64 PackedIntegerJoinKeys::unpack(UInt64 packed, size_t position) const
{
    const auto & key = keys[position];
    return (key.min_value + ((packed >> key.shift) & key.offset_mask)) & key.value_mask;
}

}
