#include <Interpreters/AggregationKeyHints.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Core/TypeId.h>
#include <base/memcmpSmall.h>

#include <algorithm>
#include <bit>
#include <cstring>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Calls `f` with the values of an integer-like column as an array of the native type.
template <typename F>
bool dispatchIntegerColumn(const IColumn & column, F && f)
{
    /// The other columns (strings, `Dynamic`, `Nothing`, ...) do not have the values as one array: `getRawData` throws.
    if (!column.isFixedAndContiguous())
        return false;

    const char * data = column.getRawData().data();
    switch (column.getDataType())
    {
        case TypeIndex::UInt8: f(reinterpret_cast<const UInt8 *>(data)); return true;
        case TypeIndex::UInt16: f(reinterpret_cast<const UInt16 *>(data)); return true;
        case TypeIndex::UInt32: f(reinterpret_cast<const UInt32 *>(data)); return true;
        case TypeIndex::UInt64: f(reinterpret_cast<const UInt64 *>(data)); return true;
        case TypeIndex::Int8: f(reinterpret_cast<const Int8 *>(data)); return true;
        case TypeIndex::Int16: f(reinterpret_cast<const Int16 *>(data)); return true;
        case TypeIndex::Int32: f(reinterpret_cast<const Int32 *>(data)); return true;
        case TypeIndex::Int64: f(reinterpret_cast<const Int64 *>(data)); return true;
        case TypeIndex::IPv4: f(reinterpret_cast<const UInt32 *>(data)); return true;
        case TypeIndex::Decimal32: f(reinterpret_cast<const Int32 *>(data)); return true;
        case TypeIndex::Decimal64: f(reinterpret_cast<const Int64 *>(data)); return true;
        case TypeIndex::DateTime64: f(reinterpret_cast<const Int64 *>(data)); return true;
        case TypeIndex::Time64: f(reinterpret_cast<const Int64 *>(data)); return true;
        default: return false;
    }
}

template <typename T>
IntegerRangeHint calculateRange(const T * data, size_t row_begin, size_t row_end)
{
    T min = data[row_begin];
    T max = data[row_begin];
    for (size_t i = row_begin + 1; i < row_end; ++i)
    {
        min = std::min(min, data[i]);
        max = std::max(max, data[i]);
    }

    /// The conversion to 64 bits extends the sign of a signed type.
    IntegerRangeHint res;
    res.is_signed = std::is_signed_v<T>;
    res.min = static_cast<UInt64>(static_cast<std::conditional_t<std::is_signed_v<T>, Int64, UInt64>>(min));
    res.max = static_cast<UInt64>(static_cast<std::conditional_t<std::is_signed_v<T>, Int64, UInt64>>(max));
    return res;
}

/// The packed part of a key is `value - base`. The difference fits in `Out`, so it is calculated in `Out`:
/// the conversion of the value to `Out` keeps the low bits (and extends the sign of a narrower signed type).
/// The differences in the type of the values are accumulated to check that all of them fit in `bits`.
/// The differences wrap on purpose: for a value below the base, and for the two's complement bits of a signed value.
template <typename T, typename Out>
NO_SANITIZE_UNSIGNED_OVERFLOW bool packColumn(const T * data, size_t row_begin, size_t row_end, const AggregationNarrowKeys::Key & key, Out * out, bool first, bool checked)
{
    using Unsigned = std::make_unsigned_t<T>;
    const Out out_base = static_cast<Out>(key.base);
    const UInt8 shift = key.shift;

    if (!checked)
    {
        if (first)
            for (size_t i = row_begin; i < row_end; ++i)
                out[i] = static_cast<Out>(static_cast<Out>(static_cast<Out>(data[i]) - out_base) << shift);
        else
            for (size_t i = row_begin; i < row_end; ++i)
                out[i] |= static_cast<Out>(static_cast<Out>(static_cast<Out>(data[i]) - out_base) << shift);
        return true;
    }

    const Unsigned base = static_cast<Unsigned>(key.base);
    Unsigned all = 0;
    if (first)
    {
        for (size_t i = row_begin; i < row_end; ++i)
        {
            all |= static_cast<Unsigned>(static_cast<Unsigned>(data[i]) - base);
            out[i] = static_cast<Out>(static_cast<Out>(static_cast<Out>(data[i]) - out_base) << shift);
        }
    }
    else
    {
        for (size_t i = row_begin; i < row_end; ++i)
        {
            all |= static_cast<Unsigned>(static_cast<Unsigned>(data[i]) - base);
            out[i] |= static_cast<Out>(static_cast<Out>(static_cast<Out>(data[i]) - out_base) << shift);
        }
    }

    /// The span of the key is inside the bounds of the type (see `setLayout`), so the difference of a value
    /// below the base wraps to a number that is not less than the span.
    return key.bits >= sizeof(T) * 8 || (static_cast<UInt64>(all) >> key.bits) == 0;
}

template <typename Out>
bool packColumns(
    const AggregationNarrowKeys & layout, const ColumnRawPtrs & key_columns, size_t row_begin, size_t row_end, Out * out, bool checked)
{
    bool fits = true;
    for (size_t k = 0; k < layout.keys.size(); ++k)
    {
        const auto & key = layout.keys[k];
        const bool first = k == 0;
        const bool is_integer = dispatchIntegerColumn(*key_columns[k], [&](const auto * data)
        {
            fits &= packColumn(data, row_begin, row_end, key, out, first, checked);
        });
        if (!is_integer)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} for aggregation by narrow keys", key_columns[k]->getName());
        if (!fits)
            return false;
    }
    return true;
}

template <typename T>
void compareWithPreviousRow(const T * data, size_t row_begin, size_t row_end, UInt8 * mask, bool first)
{
    if (first)
        for (size_t i = row_begin + 1; i < row_end; ++i)
            mask[i] = data[i] != data[i - 1];
    else
        for (size_t i = row_begin + 1; i < row_end; ++i)
            mask[i] |= data[i] != data[i - 1];
}

}

bool isIntegerLikeColumn(const IColumn & column, bool & is_signed)
{
    return dispatchIntegerColumn(column, [&](const auto * data) { is_signed = std::is_signed_v<std::remove_cvref_t<decltype(*data)>>; });
}

IntegerRangeHint calculateIntegerRange(const IColumn & column, size_t row_begin, size_t row_end)
{
    IntegerRangeHint res;
    if (!dispatchIntegerColumn(column, [&](const auto * data) { res = calculateRange(data, row_begin, row_end); }))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} is not integer-like", column.getName());
    return res;
}

/// The bounds are two's complement bits (see `IntegerRangeHint`), and the arithmetic on them wraps on purpose.
NO_SANITIZE_UNSIGNED_OVERFLOW bool AggregationNarrowKeys::setLayout(const VectorWithMemoryTracking<IntegerRangeHint> & ranges)
{
    const size_t num_keys = ranges.size();
    chassert(num_keys == keys.size());
    if (!num_keys)
        return false;

    size_t required_bits = 0;
    for (size_t i = 0; i < num_keys; ++i)
    {
        /// The bits to represent the numbers from 0 to `width`.
        const size_t bits = std::bit_width(ranges[i].width());
        if (bits > max_bits)
            return false;
        keys[i].bits = static_cast<UInt8>(bits);
        required_bits += bits;
    }

    if (required_bits > max_packed_bits)
        return false;

    packed_bits = required_bits <= 8 && (prefer_8_bits || max_packed_bits == 8) ? 8 : 16;

    /// The fewer bits the keys take, the closer to each other the cells of the table that are in use are, and the fewer
    /// keys the table can hold (see `used_bits`). So only the keys whose values have outgrown a layout get the spare
    /// bits, shared between them, as a reserve for the values of the next blocks: every new layout costs a new table.
    size_t spare_bits = packed_bits - required_bits;
    while (spare_bits)
    {
        bool given = false;
        for (size_t i = 0; i < num_keys && spare_bits; ++i)
        {
            auto & key = keys[i];
            if (key.grows && key.bits < key.value_size * 8)
            {
                ++key.bits;
                --spare_bits;
                given = true;
            }
        }
        if (!given)
            break;
    }
    used_bits = static_cast<UInt8>(packed_bits - spare_bits);

    /// The keys with a reserve take the high bits of the packed key: the unused part of their span is at the end of
    /// the table then, and not between the cells of the other keys.
    UInt8 shift = 0;
    for (const bool with_reserve : {false, true})
    {
        for (size_t i = 0; i < num_keys; ++i)
        {
            auto & key = keys[i];
            if (key.grows == with_reserve)
            {
                key.shift = shift;
                shift += key.bits;
            }
        }
    }

    for (size_t i = 0; i < num_keys; ++i)
    {
        auto & key = keys[i];

        /// The bounds of the type of the values, as 64-bit two's complement bits.
        const size_t type_bits = key.value_size * 8;
        const UInt64 type_min = key.is_signed ? ~((1ULL << (type_bits - 1)) - 1) : 0;
        const UInt64 type_max = key.is_signed ? (1ULL << (type_bits - 1)) - 1 : (type_bits == 64 ? ~0ULL : (1ULL << type_bits) - 1);

        if (key.bits >= type_bits)
        {
            /// The span covers all the values of the type.
            key.base = type_min;
            continue;
        }

        /// The range is placed in the middle of the span of the key, but the span stays inside the bounds of the type.
        /// Then the differences with the base do not wrap in the type of the values, and neither in a wider type
        /// (see `packColumn`).
        const UInt64 slack = ((1ULL << key.bits) - 1) - ranges[i].width();
        const UInt64 room_below = ranges[i].min - type_min;
        const UInt64 room_above = type_max - ranges[i].max;
        UInt64 below = std::min(slack / 2, room_below);
        if (slack - below > room_above)
            below = slack - room_above;
        key.base = ranges[i].min - below;
    }

    return true;
}

ColumnPtr AggregationNarrowKeys::pack(const ColumnRawPtrs & key_columns, size_t row_begin, size_t row_end, bool checked) const
{
    if (packed_bits == 8)
    {
        auto res = ColumnUInt8::create(row_end);
        if (!packColumns(*this, key_columns, row_begin, row_end, res->getData().data(), checked))
            return nullptr;
        return res;
    }

    auto res = ColumnUInt16::create(row_end);
    if (!packColumns(*this, key_columns, row_begin, row_end, res->getData().data(), checked))
        return nullptr;
    return res;
}

MutableColumns AggregationNarrowKeys::unpack(const PaddedPODArray<UInt16> & packed) const
{
    MutableColumns res;
    res.reserve(keys.size());
    for (size_t k = 0; k < keys.size(); ++k)
    {
        const auto & key = keys[k];
        auto column = key_column_samples[k]->cloneEmpty();
        column->reserve(packed.size());
        for (const UInt16 packed_key : packed)
        {
            const UInt64 value = key.unpack(packed_key);
            const char * bytes = reinterpret_cast<const char *>(&value);
            if constexpr (std::endian::native == std::endian::big)
                bytes += sizeof(value) - key.value_size;
            column->insertData(bytes, key.value_size);
        }
        res.push_back(std::move(column));
    }
    return res;
}

NO_SANITIZE_UNSIGNED_OVERFLOW
VectorWithMemoryTracking<IntegerRangeHint> AggregationNarrowKeys::getRanges(const PaddedPODArray<UInt16> & packed) const
{
    VectorWithMemoryTracking<IntegerRangeHint> res(keys.size());
    for (size_t k = 0; k < keys.size(); ++k)
    {
        const auto & key = keys[k];
        /// The parts of the packed keys are in the order of the values, because they do not wrap inside the span.
        const UInt16 mask = static_cast<UInt16>((1ULL << key.bits) - 1);
        UInt16 min = mask;
        UInt16 max = 0;
        for (const UInt16 packed_key : packed)
        {
            const UInt16 part = (packed_key >> key.shift) & mask;
            min = std::min(min, part);
            max = std::max(max, part);
        }
        res[k].is_signed = key.is_signed;
        res[k].min = key.base + min;
        res[k].max = key.base + max;
    }
    return res;
}

size_t findRunsOfEqualKeys(const ColumnRawPtrs & key_columns, size_t row_begin, size_t row_end, IColumn::Filter & starts_mask)
{
    if (row_begin >= row_end)
        return 0;

    starts_mask.resize(row_end);
    UInt8 * mask = starts_mask.data();
    memset(mask, 0, row_begin + 1);

    bool first = true;
    for (const auto * column : key_columns)
    {
        if (column->isFixedAndContiguous() && column->isNumeric())
        {
            const char * data = column->getRawData().data();
            switch (column->sizeOfValueIfFixed())
            {
                case 1: compareWithPreviousRow(reinterpret_cast<const UInt8 *>(data), row_begin, row_end, mask, first); break;
                case 2: compareWithPreviousRow(reinterpret_cast<const UInt16 *>(data), row_begin, row_end, mask, first); break;
                case 4: compareWithPreviousRow(reinterpret_cast<const UInt32 *>(data), row_begin, row_end, mask, first); break;
                case 8: compareWithPreviousRow(reinterpret_cast<const UInt64 *>(data), row_begin, row_end, mask, first); break;
                case 16: compareWithPreviousRow(reinterpret_cast<const UInt128 *>(data), row_begin, row_end, mask, first); break;
                default: return 0;
            }
        }
        else if (const auto * column_string = typeid_cast<const ColumnString *>(column))
        {
            const auto & offsets = column_string->getOffsets();
            const UInt8 * chars = column_string->getChars().data();
            /// The offset before the first row is zero: `offsets[-1]`.
            size_t prev_begin = offsets[static_cast<ssize_t>(row_begin) - 1];
            for (size_t i = row_begin + 1; i < row_end; ++i)
            {
                const size_t begin = offsets[i - 1];
                /// Compared in place, without a call: the strings of keys are mostly short, and a call for every
                /// row costs as much as the lookup in a hash table that a run saves.
                const bool differs
                    = !memequalSmallAllowOverflow15(chars + begin, offsets[i] - begin, chars + prev_begin, begin - prev_begin);
                mask[i] = first ? differs : (mask[i] | differs);
                prev_begin = begin;
            }
        }
        else if (const auto * column_fixed_string = typeid_cast<const ColumnFixedString *>(column))
        {
            const size_t n = column_fixed_string->getN();
            const UInt8 * chars = column_fixed_string->getChars().data();
            for (size_t i = row_begin + 1; i < row_end; ++i)
            {
                const bool differs = !memequalSmallAllowOverflow15(chars + i * n, n, chars + (i - 1) * n, n);
                mask[i] = first ? differs : (mask[i] | differs);
            }
        }
        else
            return 0;

        first = false;
    }

    if (first)
        return 0;

    /// The masks of the rows after `row_begin` are filled, and the first row always starts a run.
    size_t num_runs = 1;
    for (size_t i = row_begin + 1; i < row_end; ++i)
        num_runs += mask[i];
    mask[row_begin] = 1;
    return num_runs;
}

}
