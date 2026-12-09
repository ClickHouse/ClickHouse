#pragma once

#include <Columns/IColumn.h>
#include <base/PackedStringRef.h>
#include <base/types.h>
#include <Common/SipHash.h>

#include <bit>


namespace DB
{

/// The 16-byte key of a string. The hash join keeps it for a single `String` key in its `key_packed_string`
/// and `two_level_key_packed_string` maps, and an adaptive set derives its string fingerprints from it.
///
/// - Up to 15 bytes: the `UnhashedPackedStringRef` of the string. It is exact: byte 15 holds the length, and the bytes
///   past the end are zero. The empty string is the zero key.
/// - 16 bytes or more: `sipHash128PaddedKeyed` of the string under `hash_key`, with bit 7 of byte 15 set. No
///   short key has that bit set, so a hashed key never equals a short one. Two long strings whose other 127
///   hash bits match share a key. The hash join uses the zero key. Adaptive sets randomize the hash key for
///   each set.
///
/// The caller provides readable padding for 16-byte loads of short strings and reads up to 7 bytes past long
/// strings. `ColumnString` and `ColumnFixedString` provide this padding. For a `ColumnString` range, offsets
/// are measured from `chars`. The caller provides the first row's starting byte at `offsets[-1]`, which is
/// zero for a whole column and may be nonzero for a slice.
struct PackedStringKey
{
    static constexpr size_t max_inline_size = UnhashedPackedStringRef::MAX_SMALL_LEN;

    /// Bit 7 of byte 15, which is in `items[1]` on both byte orders.
    static constexpr UInt64 hashed_flag = UInt64(UnhashedPackedStringRef::LARGE_TAG_BYTE)
        << (std::endian::native == std::endian::little ? 56 : 0);

    static ALWAYS_INLINE UInt128 build(const char * data, size_t size, SipHashKey hash_key = {})
    {
        if (size <= max_inline_size)
            return std::bit_cast<UInt128>(UnhashedPackedStringRef::buildShort(data, size));

        UInt128 key = sipHash128PaddedKeyed(hash_key.key0, hash_key.key1, data, size);
        key.items[1] |= hashed_flag;
        return key;
    }

    /// `keys[i - begin]` = the key of row `i` of a `ColumnString`, for the rows [begin, end). The rows `i`
    /// with `skip[i] != 0` have unspecified keys. Pass null for `skip` to hash every row. On AArch64 and x86
    /// with AVX2 it hashes long strings 8 at a time: 4 in NEON lanes and 4 in general registers, or all 8 in
    /// AVX2 lanes.
    static void buildRange(
        const char * chars,
        const IColumn::Offset * offsets,
        size_t begin,
        size_t end,
        UInt128 * __restrict keys,
        const UInt8 * skip,
        SipHashKey hash_key = {});

    /// `keys[i]` = the key of row `i` of a `ColumnFixedString` of `n` bytes, for i in [0, num_rows). It
    /// hashes values of 16 bytes or more 8 at a time where `buildRange` does.
    static void buildFixedRange(const char * chars, size_t n, size_t num_rows, UInt128 * __restrict keys, SipHashKey hash_key = {});

    /// `keys[j]` = the key of row `rows[j]` of a `ColumnString`, for j in [0, num_rows). The caller
    /// guarantees that the row indices are strictly increasing and each string has at least 16 bytes. It
    /// hashes them 8 at a time where `buildRange` does.
    static void buildLongRows(
        const char * chars,
        const IColumn::Offset * offsets,
        const UInt32 * rows,
        size_t num_rows,
        UInt128 * __restrict keys,
        SipHashKey hash_key = {});
};

}
