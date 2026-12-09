#include <cstddef>
#include <Interpreters/PackedStringKey.h>

#if (defined(__aarch64__) && defined(__ARM_NEON)) || defined(__AVX2__)
#    include <Common/SipHashStringsImpl.h>

#    include <algorithm>
#    include <cstring>
#    include <span>
#endif


namespace DB
{

#if (defined(__aarch64__) && defined(__ARM_NEON)) || defined(__AVX2__)

namespace
{

using SipHashStrings::chunk_rows;

/// The bucket of a row is its number of 8-byte words, up to `SipHashStrings::exact_buckets`. A row is hashed when its
/// bucket is at least `first_long_bucket`.
constexpr uint8_t first_long_bucket = 2;
static_assert(PackedStringKey::max_inline_size == first_long_bucket * sizeof(UInt64) - 1);

/// Writes `UnhashedPackedStringRef::buildShort` of the string into `key`. `size` must be at most 15. It reads 16 bytes from `data`.
ALWAYS_INLINE void shortKey(const char * data, size_t size, UInt128 * key)
{
    const auto ref = UnhashedPackedStringRef::buildShort(data, size);
    memcpy(key, &ref, sizeof(ref));
}

/// Builds the keys of 1 to `chunk_rows` rows under `hash_key`. Row `r` is the chars [offsets[r], offsets[r +
/// 1]): for the rows of a `ColumnString` from row `begin` on, `offsets` is the offsets of the column plus
/// `begin - 1`, and `skip` is the skip bytes of the column plus `begin`, see `buildRange`.
void buildChunk(
    const char * chars, const UInt64 * offsets, const UInt8 * skip, size_t num_rows, UInt128 * __restrict keys, SipHashKey hash_key)
{
    uint8_t buckets[chunk_rows + 32];
    UInt32 long_rows[chunk_rows];

    SipHashStrings::lengthBuckets(offsets, num_rows, buckets);
    const auto [min_bucket, max_bucket] = std::ranges::minmax(std::span(buckets, num_rows));

    if (max_bucket < first_long_bucket)
    {
        /// Clang does not unroll this loop on aarch64 by itself. Unrolled, it loads the offsets and stores the keys in
        /// pairs, and it updates the loop counter once per 4 rows.
#pragma clang loop unroll_count(4)
        for (size_t r = 0; r < num_rows; ++r)
            shortKey(chars + offsets[r], offsets[r + 1] - offsets[r], keys + r);
        return;
    }

    /// A short key costs less than checking whether its row is skipped, so only a chunk with long rows reads the skip
    /// bytes. Clang vectorizes this OR, so it costs less than the loop below.
    UInt8 any_skipped = 0;
    for (size_t r = 0; r < num_rows; ++r)
        any_skipped |= skip[r];

    /// Some rows are skipped, and all the other rows are long.
    bool only_long_unskipped = false;
    if (any_skipped)
    {
        uint8_t min_unskipped = 0xFF;
        for (size_t r = 0; r < num_rows; ++r)
        {
            const uint8_t skipped = skip[r] ? 0xFF : 0;
            min_unskipped = std::min<uint8_t>(min_unskipped, buckets[r] | skipped);
            /// A skipped row gets bucket 0, so it is not hashed.
            buckets[r] &= ~skipped;
        }
        only_long_unskipped = min_unskipped >= first_long_bucket;
    }

    size_t num_long = num_rows;
    if (only_long_unskipped)
    {
        /// No short keys are built: the long rows go to the front of `long_rows` and `buckets`, and the skipped rows
        /// get no key.
        num_long = 0;
#pragma clang loop unroll_count(4)
        for (size_t r = 0; r < num_rows; ++r)
        {
            const uint8_t bucket = buckets[r];
            long_rows[num_long] = static_cast<UInt32>(r);
            buckets[num_long] = bucket;
            num_long += bucket >= first_long_bucket;
        }
    }
    /// `hashRows` sets the keys of the long rows, so when all the rows are long no short keys are built.
    else if (min_bucket >= first_long_bucket)
    {
        for (size_t r = 0; r < num_rows; ++r)
            long_rows[r] = static_cast<UInt32>(r);
    }
    else
    {
        /// Every row gets a short key, a wrong one for a skipped long row. The long rows go to `long_rows`, and their
        /// buckets go to the front of `buckets`.
        num_long = 0;
        /// Unrolled for the same reason as the loop above.
#pragma clang loop unroll_count(4)
        for (size_t r = 0; r < num_rows; ++r)
        {
            const uint8_t bucket = buckets[r];
            /// Every row is written to the next place in both arrays, and `num_long` moves past the long rows only. So
            /// the loop has no branch on the length: with mixed lengths such a branch would often be mispredicted.
            long_rows[num_long] = static_cast<UInt32>(r);
            buckets[num_long] = bucket;
            num_long += bucket >= first_long_bucket;
            /// `hashRows` overwrites the keys of the long rows, so for them `% 16` only has to keep the index into
            /// the mask table of `buildShort` in range. `% 16` is one AND, while `std::min` would need a compare and a select.
            shortKey(chars + offsets[r], (offsets[r + 1] - offsets[r]) % 16, keys + r);
        }
    }

    SipHashStrings::hashRows<PackedStringKey::hashed_flag>(chars, offsets, long_rows, buckets, num_long, keys, hash_key);
}

}

#endif

void PackedStringKey::buildRange(
    const char * chars,
    const IColumn::Offset * offsets,
    size_t begin,
    size_t end,
    UInt128 * __restrict keys,
    const UInt8 * skip,
    SipHashKey hash_key)
{
#if (defined(__aarch64__) && defined(__ARM_NEON)) || defined(__AVX2__)
    static constexpr UInt8 no_skip[chunk_rows]{};
    for (size_t chunk_begin = begin; chunk_begin < end; chunk_begin += chunk_rows)
        buildChunk(
            chars,
            offsets + chunk_begin - 1,
            skip ? skip + chunk_begin : no_skip,
            std::min(chunk_rows, end - chunk_begin),
            keys + (chunk_begin - begin),
            hash_key);

#    ifndef NDEBUG
    for (size_t i = begin; i < end; ++i)
        chassert((skip && skip[i]) || keys[i - begin] == build(chars + offsets[ssize_t(i) - 1], offsets[i] - offsets[ssize_t(i) - 1], hash_key));
#    endif
#else
    for (size_t i = begin; i < end; ++i)
        if (!skip || !skip[i])
            keys[i - begin] = build(chars + offsets[ssize_t(i) - 1], offsets[i] - offsets[ssize_t(i) - 1], hash_key);
#endif
}

void PackedStringKey::buildFixedRange(const char * chars, size_t n, size_t num_rows, UInt128 * __restrict keys, SipHashKey hash_key)
{
    size_t row = 0;
#if (defined(__aarch64__) && defined(__ARM_NEON)) || defined(__AVX2__)
    /// Values of one length need no sorting by length: every group of `hashGroup` runs interleaved to the
    /// end.
    if (n > max_inline_size)
    {
        for (; row + SipHashStrings::group_size <= num_rows; row += SipHashStrings::group_size)
        {
            const char * group_chars = chars + row * n;
            UInt128 * group_keys = keys + row;
            SipHashStrings::hashGroup<hashed_flag>(
                [&](size_t i) ALWAYS_INLINE { return std::pair{group_chars + i * n, n}; },
                [&](size_t i) ALWAYS_INLINE { return group_keys + i; },
                hash_key);
        }
    }
#endif
    for (; row < num_rows; ++row)
        keys[row] = build(chars + row * n, n, hash_key);
}

void PackedStringKey::buildLongRows(
    const char * chars,
    const IColumn::Offset * offsets,
    const UInt32 * rows,
    size_t num_rows,
    UInt128 * __restrict keys,
    SipHashKey hash_key)
{
#if (defined(__aarch64__) && defined(__ARM_NEON)) || defined(__AVX2__)
    size_t first = 0;
    while (first < num_rows)
    {
        /// A chunk of `hashRows`: the listed rows among the `chunk_rows` rows from row `rows[first]` on.
        const size_t chunk_begin = rows[first];
        const UInt64 * chunk_offsets = offsets + chunk_begin - 1;
        UInt32 chunk_row[chunk_rows];
        uint8_t buckets[chunk_rows + 32];
        UInt128 chunk_keys[chunk_rows];
        size_t count = 0;
        for (; first + count < num_rows && rows[first + count] - chunk_begin < chunk_rows; ++count)
        {
            const UInt32 row = static_cast<UInt32>(rows[first + count] - chunk_begin);
            chunk_row[count] = row;
            /// The bucket that `SipHashStrings::lengthBuckets` gives the row.
            buckets[count] = static_cast<uint8_t>(
                std::min<UInt64>((chunk_offsets[row + 1] - chunk_offsets[row]) / 8, SipHashStrings::exact_buckets));
        }
        SipHashStrings::hashRows<hashed_flag>(chars, chunk_offsets, chunk_row, buckets, count, chunk_keys, hash_key);
        for (size_t i = 0; i < count; ++i)
            keys[first + i] = chunk_keys[chunk_row[i]];
        first += count;
    }
#else
    for (size_t j = 0; j < num_rows; ++j)
    {
        const size_t row = rows[j];
        keys[j] = build(chars + offsets[ssize_t(row) - 1], offsets[row] - offsets[ssize_t(row) - 1], hash_key);
    }
#endif
}

}
