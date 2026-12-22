#pragma once

#include <base/defines.h>
#include <base/simd.h>
#include <base/simd_intrinsics.h>
#include <base/types.h>

#include <bit>
#include <cstddef>

namespace DB
{

/// A set of bytes (i.e. at most 256 elements) with two operations:
///   - `contains`: an O(1) membership test of a single byte;
///   - `find`: the position of the first byte in a range that is in the set (or, alternatively, the first byte that is not in the set).
///
/// `find` is vectorized: the membership of 16 consecutive bytes is tested at once,
/// with two table lookups per byte (`pshufb` on x86, `tbl` on ARM).
/// Each lookup is indexed by one nibble (half of the byte), because these instructions look up a 16-entry table.
/// Think of all 256 bytes as a 16x16 grid: the high nibble (the upper 4 bits) picks the row, the low nibble (the lower 4 bits) picks the column.
/// Every row that has at least one member is assigned its own bit.
/// `high_nibble_table[row]` holds the bit of the row.
/// `low_nibble_table[column]` holds the bits of all rows that have a member in the column.
/// A byte is in the set iff `high_nibble_table[row] & low_nibble_table[column]` is non-zero, i.e. iff the bit of its row is present in its column.
///
/// A table entry is one byte and holds at most 8 bits, so at most 8 rows may have members.
/// That is enough for any set of ASCII characters, which occupy the rows 0 to 7.
/// A set with members in more than 8 rows is searched by the scalar loop only.
class ByteSetLookup
{
public:
    static constexpr size_t BLOCK_SIZE = 16;

    constexpr ByteSetLookup() = default;

    /// The set of all bytes for which `predicate` returns true.
    template <typename Predicate>
    static constexpr ByteSetLookup fromPredicate(Predicate && predicate)
    {
        ByteSetLookup set;
        for (int c = 0; c < 256; ++c)
        {
            if (predicate(static_cast<char>(c)))
                set.add(static_cast<char>(c));
        }
        return set;
    }

    constexpr void add(char c)
    {
        auto byte = static_cast<UInt8>(c);
        if (table[byte])
            return;

        table[byte] = true;
        UInt8 high = byte >> 4;
        UInt8 low = byte & 0x0F;

        /// See the class comment: `high` is the row of the byte, `low` is the column.
        /// The rows are assigned their bits in the order of their first appearance, because there are 16 rows,
        /// but a table entry has only 8 bits, so `1 << high` would not fit.
        if (!high_nibble_bit[high])
        {
            if (num_high_nibbles == 8)
            {
                vectorized = false;
                return;
            }

            high_nibble_bit[high] = static_cast<UInt8>(1u << num_high_nibbles);
            ++num_high_nibbles;
        }

        low_nibble_table[low] |= high_nibble_bit[high];
        high_nibble_table[high] = high_nibble_bit[high];
    }

    [[nodiscard]] ALWAYS_INLINE constexpr bool contains(char c) const
    {
        return table[static_cast<UInt8>(c)];
    }

    /// Returns the first byte in [begin, end) whose membership in the set equals `positive`, or `end`.
    template <bool positive>
    ALWAYS_INLINE const char * find(const char * begin, const char * end) const
    {
        const char * pos = begin;

        if (end - pos >= SCALAR_PREFIX)
        {
            /// The callers mostly search short ranges where the byte is found within the first few positions,
            /// so these are checked one by one before paying for a vector iteration that would mostly look past the found byte.
            /// The constant trip count lets the compiler unroll this loop into a straight sequence of table lookups.
            for (ptrdiff_t i = 0; i < SCALAR_PREFIX; ++i)
            {
                if (contains(pos[i]) == positive)
                    return pos + i;
            }

            pos += SCALAR_PREFIX;

#if defined(__SSSE3__) || CH_SIMD_ARM
            if (vectorized)
                pos = findVectorized<positive>(pos, end);
#endif
        }

        for (; pos < end; ++pos)
        {
            if (contains(*pos) == positive)
                return pos;
        }

        return end;
    }

    /// The distance between the bits of adjacent bytes in the result of `matchBlock`.
    static constexpr size_t MATCH_STRIDE = CH_SIMD_ARM ? 4 : 1;

    /// Tests the membership of the `BLOCK_SIZE` bytes at `pos`:
    /// bit `i * MATCH_STRIDE` of the result is set iff byte `i` is in the set, and the other bits are zero.
    /// All `BLOCK_SIZE` bytes must be readable.
    ALWAYS_INLINE UInt64 matchBlock(const char * pos) const
    {
#if defined(__SSSE3__) || CH_SIMD_ARM
        if (vectorized)
        {
            UInt8x16 bytes;
            SIMD::load(bytes, pos);
#if CH_SIMD_ARM
            return getNibbleMask(containsVector(bytes)) & 0x1111111111111111;
#else
            return SIMD::bitMask16(containsVector(bytes));
#endif
        }
#endif
        UInt64 mask = 0;
        for (size_t i = 0; i < BLOCK_SIZE; ++i)
            mask |= static_cast<UInt64>(contains(pos[i])) << (i * MATCH_STRIDE);
        return mask;
    }

    /// The same as `matchBlock`, but bit `i` is set iff byte `i` is in the set on every target. It is slower on AArch64.
    ALWAYS_INLINE UInt16 matchBlockDense(const char * pos) const
    {
#if defined(__SSSE3__) || CH_SIMD_ARM
        if (vectorized)
        {
            UInt8x16 bytes;
            SIMD::load(bytes, pos);
            return SIMD::bitMask16(containsVector(bytes));
        }
#endif
        UInt16 mask = 0;
        for (size_t i = 0; i < BLOCK_SIZE; ++i)
            mask |= static_cast<UInt16>(contains(pos[i]) << i);
        return mask;
    }

private:
    static constexpr ptrdiff_t SCALAR_PREFIX = 16;

#if defined(__SSSE3__) || CH_SIMD_ARM
    /// Tests the membership of 16 bytes at once: 0xFF in the lanes of the bytes that are in the set, 0x00 in the others.
    [[nodiscard]] ALWAYS_INLINE UInt8x16 containsVector(const UInt8x16 & bytes) const
    {
        const auto low_table = __builtin_bit_cast(UInt8x16, low_nibble_table);
        const auto high_table = __builtin_bit_cast(UInt8x16, high_nibble_table);

        const UInt8x16 low = SIMD::shuffleBytes(low_table, bytes & 0x0F);
        const UInt8x16 high = SIMD::shuffleBytes(high_table, bytes >> 4);
        UInt8x16 res;
        SIMD::maskToLanes(SIMD::nonZero(UInt8x16(low & high)), res);
        return res;
    }

    /// Scans whole blocks. Returns the position of the first byte matching the search,
    /// or the position from which fewer than `BLOCK_SIZE` bytes remain.
    template <bool positive>
    const char * findVectorized(const char * pos, const char * end) const
    {
        for (; end - pos >= static_cast<ptrdiff_t>(BLOCK_SIZE); pos += BLOCK_SIZE)
        {
            UInt8x16 bytes;
            SIMD::load(bytes, pos);

            auto match = containsVector(bytes);
            if constexpr (!positive)
                match = ~match;

            /// The first matching byte is the lowest non-zero byte, little-endian.
            const auto halves = __builtin_bit_cast(UInt64x2, match);
            if (halves[0])
                return pos + std::countr_zero(halves[0]) / 8;
            if (halves[1])
                return pos + 8 + std::countr_zero(halves[1]) / 8;
        }

        return pos;
    }
#endif

    bool table[256]{};
    UInt8 low_nibble_table[16]{};
    UInt8 high_nibble_table[16]{};
    UInt8 high_nibble_bit[16]{};
    size_t num_high_nibbles = 0;
    bool vectorized = true;
};

}
