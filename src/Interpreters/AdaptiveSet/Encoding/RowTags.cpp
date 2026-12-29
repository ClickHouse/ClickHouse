#include <Interpreters/AdaptiveSet/Encoding/RowTags.h>

#include <Common/wyhash.h>
#include <base/defines.h>
#include <base/unaligned.h>

#include <algorithm>


namespace DB
{

namespace
{

/// The tags of a chunk of this many rows are mixed one part at a time, so that each loop runs over one
/// column.
constexpr size_t chunk_rows = 256;

/// Returns a mix of the `size` bytes at `data` and of `size`: its first 16 bytes and, past 16 bytes, its last
/// 16 bytes. No branch depends on the size. The caller guarantees that 16 bytes before `data` and 16 bytes
/// after `data + size` can be read, as the padding of a `PaddedPODArray` allows: the windows of a short value
/// reach past it, and the bytes outside the value are masked off or not selected. The loads are
/// little-endian, so the masks keep the bytes of the value on every platform.
ALWAYS_INLINE UInt64 mixBytes(const UInt8 * data, size_t size)
{
    const auto load = [](const UInt8 * address) { return unalignedLoadLittleEndian<UInt64>(address); };
    const size_t head = std::min<size_t>(size, 16);
    const UInt64 low_mask = head >= 8 ? ~UInt64(0) : (UInt64(1) << (8 * head)) - 1;
    const UInt64 high_mask = head <= 8 ? 0 : (head == 16 ? ~UInt64(0) : (UInt64(1) << (8 * (head - 8))) - 1);
    const UInt64 first = wyhash_detail::mix((load(data) & low_mask) ^ wyhash_detail::secret[0], (load(data + 8) & high_mask) ^ wyhash_detail::secret[1]);
    const UInt64 last = wyhash_detail::mix(load(data + size - 16) ^ wyhash_detail::secret[2], load(data + size - 8) ^ size);
    return first ^ (size > 16 ? last : size);
}

/// The value of a `NULL` in a tag takes the place of a value that `hash128` never sees: it hashes only the
/// flag of a `NULL`.
constexpr UInt64 null_tag_value = 0x9E3779B97F4A7C15ULL;

/// Mixes `value_at(row)` for the rows `row_at(0)`, ..., `row_at(count - 1)` into `hashes[i]`, and
/// `null_tag_value` for the rows that `null_map` marks. One loop per column keeps the loop short and free of
/// branches.
template <typename RowAt, typename ValueAt>
ALWAYS_INLINE void mixIntoTags(const UInt8 * null_map, RowAt && row_at, size_t count, UInt64 * __restrict hashes, ValueAt && value_at)
{
    if (null_map)
    {
        for (size_t i = 0; i < count; ++i)
        {
            const size_t row = row_at(i);
            const UInt64 value = value_at(row);
            hashes[i] = wyhash_detail::mix(hashes[i] ^ (null_map[row] ? null_tag_value : value), wyhash_detail::secret[1]);
        }
    }
    else
    {
        for (size_t i = 0; i < count; ++i)
            hashes[i] = wyhash_detail::mix(hashes[i] ^ value_at(row_at(i)), wyhash_detail::secret[1]);
    }
}

}

RowTags::RowTags(const ColumnRawPtrs & key_columns)
{
    for (size_t i = 0; can_tag && i < key_columns.size(); ++i)
        can_tag = ColumnsHashing::Hash128ManyRows::addParts(*key_columns[i], parts);
}

template <typename RowAt>
void RowTags::mixPart(const Part & part, RowAt row_at, size_t count, UInt64 * __restrict hashes)
{
    const UInt8 * data = part.data;
    const auto mix = [&](auto && value_at) { mixIntoTags(part.null_map, row_at, count, hashes, value_at); };
    const auto load = [](const UInt8 * address) { return unalignedLoad<UInt64>(address); };
    if (part.offsets)
    {
        const IColumn::Offset * offsets = part.offsets;
        mix([&](size_t row) ALWAYS_INLINE
        {
            const auto start = offsets[static_cast<ssize_t>(row) - 1];
            return mixBytes(data + start, offsets[row] - start);
        });
        return;
    }

    /// A value of up to 8 bytes is mixed as it is, a value of 16 or 32 bytes by its words, and a
    /// `FixedString` of another width by `mixBytes`.
    switch (part.size)
    {
        case 1: mix([&](size_t row) ALWAYS_INLINE { return UInt64(data[row]); }); return;
        case 2: mix([&](size_t row) ALWAYS_INLINE { return UInt64(unalignedLoad<UInt16>(data + row * 2)); }); return;
        case 4: mix([&](size_t row) ALWAYS_INLINE { return UInt64(unalignedLoad<UInt32>(data + row * 4)); }); return;
        case 8: mix([&](size_t row) ALWAYS_INLINE { return load(data + row * 8); }); return;
        case 16:
            mix([&](size_t row) ALWAYS_INLINE
            {
                const UInt8 * value = data + row * 16;
                return wyhash_detail::mix(load(value) ^ wyhash_detail::secret[0], load(value + 8) ^ wyhash_detail::secret[2]);
            });
            return;
        case 32:
            mix([&](size_t row) ALWAYS_INLINE
            {
                const UInt8 * value = data + row * 32;
                const UInt64 first = wyhash_detail::mix(load(value) ^ wyhash_detail::secret[0], load(value + 8) ^ wyhash_detail::secret[2]);
                return wyhash_detail::mix(first ^ load(value + 16), load(value + 24) ^ wyhash_detail::secret[3]);
            });
            return;
        default:
        {
            const size_t size = part.size;
            mix([&](size_t row) ALWAYS_INLINE { return mixBytes(data + row * size, size); });
            return;
        }
    }
}

template <typename RowAt>
void RowTags::buildTags(RowAt row_at, size_t num_rows, UInt32 * __restrict tags, UInt64 seed) const
{
    chassert(can_tag);
    UInt64 hashes[chunk_rows];
    for (size_t chunk_begin = 0; chunk_begin < num_rows; chunk_begin += chunk_rows)
    {
        const size_t count = std::min(chunk_rows, num_rows - chunk_begin);
        std::fill_n(hashes, count, seed);
        for (const auto & part : parts)
            mixPart(part, [&](size_t i) ALWAYS_INLINE { return row_at(chunk_begin + i); }, count, hashes);
        for (size_t i = 0; i < count; ++i)
            tags[chunk_begin + i] = static_cast<UInt32>(hashes[i] ^ (hashes[i] >> 32));
    }
}

void RowTags::buildRange(size_t begin, size_t end, UInt32 * __restrict tags, UInt64 seed) const
{
    buildTags([begin](size_t i) ALWAYS_INLINE { return begin + i; }, end - begin, tags, seed);
}

void RowTags::buildListedRows(size_t begin, const UInt32 * rows, size_t num_rows, UInt32 * __restrict tags, UInt64 seed) const
{
    buildTags([begin, rows](size_t i) ALWAYS_INLINE { return begin + rows[i]; }, num_rows, tags, seed);
}

}
