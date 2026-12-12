#pragma once

#include <base/types.h>

#include <bit>
#include <cstddef>
#include <cstdint>
#include <utility>

#if defined(__SSE2__)
#    include <immintrin.h>
#endif

namespace DB
{

/// Bit masks of the positions of given bytes in 64-byte blocks: a single comparison pass
/// replaces one search call per occurrence, which dominates when occurrences are dense (short rows, short strings).
///
/// The masks are computed with SSE2/AVX2 on x86. Elsewhere `has_byte_match_mask` is false and
/// the callers keep their scalar code paths.

#if defined(__SSE2__)
inline constexpr bool has_byte_match_mask = true;

/// Bit `i` is set iff `data[i] == byte`, for `i` in [0, 64).
inline uint64_t byteMatchMask64(const char * data, char byte)
{
#    if defined(__AVX2__)
    const __m256i needle = _mm256_set1_epi8(byte);
    const uint64_t low = static_cast<uint32_t>(
        _mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i *>(data)), needle)));
    const uint64_t high = static_cast<uint32_t>(
        _mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i *>(data + 32)), needle)));
    return low | (high << 32);
#    else
    const __m128i needle = _mm_set1_epi8(byte);
    uint64_t mask = 0;
    for (size_t i = 0; i < 4; ++i)
        mask |= static_cast<uint64_t>(static_cast<uint16_t>(
                    _mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(data + i * 16)), needle))))
            << (i * 16);
    return mask;
#    endif
}
#else
inline constexpr bool has_byte_match_mask = false;

inline uint64_t byteMatchMask64(const char * data, char byte)
{
    uint64_t mask = 0;
    for (size_t i = 0; i < 64; ++i)
        mask |= static_cast<uint64_t>(data[i] == byte) << i;
    return mask;
}
#endif

/// Calls `f(pointer)` for the bytes in [begin, end) that equal `byte` or `other_byte`, in order.
/// `f` returns where to continue (after the match): the matches before that are skipped,
/// e.g. the rest of a string when only the first match in it matters.
template <typename F>
void forEachByteMatch(const UInt8 * begin, const UInt8 * end, UInt8 byte, UInt8 other_byte, F && f)
{
    const UInt8 * pos = begin;
    if constexpr (has_byte_match_mask)
    {
        while (end - pos >= 64)
        {
            const char * data = reinterpret_cast<const char *>(pos);
            uint64_t mask = byteMatchMask64(data, static_cast<char>(byte));
            if (other_byte != byte)
                mask |= byteMatchMask64(data, static_cast<char>(other_byte));

            const UInt8 * next = pos + 64;
            while (mask)
            {
                const UInt8 * resume = f(pos + std::countr_zero(mask));
                if (resume >= next)
                {
                    next = resume;
                    break;
                }
                mask &= ~uint64_t{0} << (resume - pos); /// `resume - pos` is in [1, 63] here.
            }
            pos = next;
        }
    }
    while (pos < end)
    {
        if (*pos == byte || *pos == other_byte)
            pos = f(pos);
        else
            ++pos;
    }
}

template <typename F>
void forEachByteMatch(const UInt8 * begin, const UInt8 * end, UInt8 byte, F && f)
{
    forEachByteMatch(begin, end, byte, byte, std::forward<F>(f));
}

/// Advances `pos` over at most `max_rows` rows ending with '\n' in [pos, end) and returns their number.
/// Stops at the first byte that is one of `special` (`pos` then points to it), after the `max_rows`-th '\n'
/// (`pos` then points just past it), or at the last whole 64-byte block before `end`; the caller handles the rest.
template <char... special>
size_t skipRowsEndingWithNewline(char *& pos, const char * end, size_t max_rows)
{
    size_t rows = 0;
    if constexpr (has_byte_match_mask)
    {
        while (rows < max_rows && end - pos >= 64)
        {
            uint64_t newlines = byteMatchMask64(pos, '\n');
            const uint64_t specials = (uint64_t{0} | ... | byteMatchMask64(pos, special));
            const size_t block_size = specials ? std::countr_zero(specials) : 64;
            if (specials)
                newlines &= (uint64_t{1} << block_size) - 1; /// `block_size` < 64 here.

            const size_t count = std::popcount(newlines);
            if (rows + count >= max_rows)
            {
                for (size_t i = rows + 1; i < max_rows; ++i)
                    newlines &= newlines - 1; /// Clear the lowest set bit.
                pos += std::countr_zero(newlines) + 1;
                return max_rows;
            }

            rows += count;
            pos += block_size;
            if (specials)
                break;
        }
    }
    return rows;
}

}
