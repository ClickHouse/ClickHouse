#include <Common/SipHash.h>
#include <Common/SipHashStrings.h>
#include <Common/SipHashStringsImpl.h>
#include <base/simd.h>
#include <base/unaligned.h>

#include <algorithm>
#include <array>
#include <cstring>

#if CH_SIMD_ARM || defined(__AVX2__)

namespace
{

using SipHashStrings::chunk_rows;
using SipHashStrings::group_size;

/// The `rows` argument of `hashRows` for hashing all the rows of a chunk: 0, 1, ..., `chunk_rows - 1`.
constexpr auto all_rows = []
{
    std::array<UInt32, chunk_rows> rows{};
    for (size_t r = 0; r < chunk_rows; ++r)
        rows[r] = static_cast<UInt32>(r);
    return rows;
}();

/// The hashes of at most `chunk_rows` rows, `offsets` as in `SipHashStrings::hashRows`.
void hashChunk(const char * chars, const UInt64 * offsets, size_t num_rows, UInt128 * hashes)
{
    uint8_t buckets[chunk_rows + 32];
    SipHashStrings::lengthBuckets(offsets, num_rows, buckets);
    SipHashStrings::hashRows(chars, offsets, all_rows.data(), buckets, num_rows, hashes);
}

}

void sipHash128PaddedStrings(const char * chars, const UInt64 * offsets, size_t num_rows, UInt128 * hashes)
{
    for (size_t begin = 0; begin < num_rows; begin += chunk_rows)
        hashChunk(chars, offsets + begin - 1, std::min(num_rows - begin, chunk_rows), hashes + begin);
}

void sipHash128PaddedFixedStrings(const char * chars, size_t n, size_t num_rows, UInt128 * hashes)
{
    size_t r = 0;
    for (; r + group_size <= num_rows; r += group_size)
    {
        const char * group_chars = chars + r * n;
        UInt128 * group_hashes = hashes + r;
        SipHashStrings::hashGroup<0>(
            [&](size_t i) ALWAYS_INLINE { return std::pair{group_chars + i * n, n}; },
            [&](size_t i) ALWAYS_INLINE { return group_hashes + i; });
    }
    for (; r < num_rows; ++r)
        hashes[r] = sipHash128Padded(chars + r * n, n);
}

void sipHash128PaddedStringRows(const char * chars, const UInt64 * offsets, const UInt32 * rows, size_t num_rows, UInt128 * hashes)
{
    for (size_t begin = 0; begin < num_rows; begin += chunk_rows)
    {
        const size_t count = std::min(num_rows - begin, chunk_rows);
        uint8_t buckets[chunk_rows + 32];
        for (size_t i = 0; i < count; ++i)
        {
            const ssize_t r = rows[begin + i];
            buckets[i] = static_cast<uint8_t>(std::min<UInt64>((offsets[r] - offsets[r - 1]) / 8, SipHashStrings::exact_buckets));
        }
        /// Row `r` of `hashRows` is [offsets[r - 1], offsets[r]).
        SipHashStrings::hashRows(chars, offsets - 1, rows + begin, buckets, count, hashes);
    }
}

void sipHash128PaddedFixedStringRows(const char * chars, size_t n, const UInt32 * rows, size_t num_rows, UInt128 * hashes)
{
    size_t j = 0;
    for (; j + group_size <= num_rows; j += group_size)
    {
        const UInt32 * group_rows = rows + j;
        SipHashStrings::hashGroup<0>(
            [&](size_t i) ALWAYS_INLINE { return std::pair{chars + group_rows[i] * n, n}; },
            [&](size_t i) ALWAYS_INLINE { return hashes + group_rows[i]; });
    }
    for (; j < num_rows; ++j)
        hashes[rows[j]] = sipHash128Padded(chars + rows[j] * n, n);
}

bool sipHashManyRowsIsVectorized()
{
    return true;
}

#else

void sipHash128PaddedStrings(const char * chars, const UInt64 * offsets, size_t num_rows, UInt128 * hashes)
{
    for (size_t i = 0; i < num_rows; ++i)
        hashes[i] = sipHash128Padded(chars + offsets[ssize_t(i) - 1], offsets[i] - offsets[ssize_t(i) - 1]);
}

void sipHash128PaddedFixedStrings(const char * chars, size_t n, size_t num_rows, UInt128 * hashes)
{
    for (size_t i = 0; i < num_rows; ++i)
        hashes[i] = sipHash128Padded(chars + i * n, n);
}

void sipHash128PaddedStringRows(const char * chars, const UInt64 * offsets, const UInt32 * rows, size_t num_rows, UInt128 * hashes)
{
    for (size_t i = 0; i < num_rows; ++i)
    {
        const ssize_t r = rows[i];
        hashes[r] = sipHash128Padded(chars + offsets[r - 1], offsets[r] - offsets[r - 1]);
    }
}

void sipHash128PaddedFixedStringRows(const char * chars, size_t n, const UInt32 * rows, size_t num_rows, UInt128 * hashes)
{
    for (size_t i = 0; i < num_rows; ++i)
        hashes[rows[i]] = sipHash128Padded(chars + rows[i] * n, n);
}

bool sipHashManyRowsIsVectorized()
{
    return false;
}

#endif

namespace
{

/// The functions below hash at most this many rows at a time, from buffers on the stack.
constexpr size_t stack_rows = 256;

/// `sipHash64` of some bytes is the XOR of the two halves of their `sipHash128`.
void fold(const UInt128 * hashes128, size_t num_rows, UInt64 * hashes)
{
    for (size_t i = 0; i < num_rows; ++i)
        hashes[i] = hashes128[i].items[0] ^ hashes128[i].items[1];
}

void storeLittleEndian(char * pos, UInt64 hash)
{
    unalignedStoreLittleEndian<UInt64>(pos, hash);
}

void storeLittleEndian(char * pos, UInt128 hash)
{
    unalignedStoreLittleEndian<UInt64>(pos, hash.items[UInt128::_impl::little(0)]);
    unalignedStoreLittleEndian<UInt64>(pos + 8, hash.items[UInt128::_impl::little(1)]);
}

/// Sets `hashes[i]` to the hash of `hashes[i]` and `rhs(i)`.
template <typename T, typename Rhs>
void combine(T * hashes, Rhs && rhs, size_t num_rows)
{
    constexpr size_t pair_size = 2 * sizeof(T);
    /// 8 bytes before the first pair and after the last one, as `sipHash128PaddedFixedStrings` requires.
    char pairs[8 + stack_rows * pair_size + 8];
    memset(pairs, 0, 8);
    for (size_t begin = 0; begin < num_rows; begin += stack_rows)
    {
        const size_t rows = std::min(num_rows - begin, stack_rows);
        for (size_t i = 0; i < rows; ++i)
        {
            storeLittleEndian(pairs + 8 + i * pair_size, hashes[begin + i]);
            storeLittleEndian(pairs + 8 + i * pair_size + sizeof(T), rhs(begin + i));
        }
        memset(pairs + 8 + rows * pair_size, 0, 8);
        if constexpr (std::is_same_v<T, UInt128>)
            sipHash128PaddedFixedStrings(pairs + 8, pair_size, rows, hashes + begin);
        else
            sipHash64PaddedFixedStrings(pairs + 8, pair_size, rows, hashes + begin);
    }
}

/// The hash of `hash` and `rhs`, the same as `combine` calculates for a row.
template <typename T>
T combineOne(T hash, T rhs)
{
    char pair[2 * sizeof(T)];
    storeLittleEndian(pair, hash);
    storeLittleEndian(pair + sizeof(T), rhs);
    if constexpr (std::is_same_v<T, UInt128>)
        return sipHash128(pair, sizeof(pair));
    else
        return sipHash64(pair, sizeof(pair));
}

/// Per chunk of rows, each element position is combined at once into the rows that have an element there.
template <typename T>
void combineArrays(T * all_hashes, const T * element_hashes, const UInt64 * offsets, size_t num_all_rows)
{
    /// Below this many rows `combine` hashes one row at a time, so the rows left are finished here one by one.
    constexpr size_t min_rows = 8;
    std::array<UInt64, stack_rows> starts{};
    std::array<UInt64, stack_rows> sizes{};
    std::array<UInt32, stack_rows> rows{};
    std::array<T, stack_rows> chains{};
    for (size_t begin = 0; begin < num_all_rows; begin += stack_rows)
    {
        const size_t num_rows = std::min(num_all_rows - begin, stack_rows);
        T * hashes = all_hashes + begin;
        for (size_t i = 0; i < num_rows; ++i)
        {
            starts[i] = offsets[ssize_t(begin + i) - 1];
            sizes[i] = offsets[begin + i] - starts[i];
        }

        /// `rows` holds the rows with an element at `position`, in order, and `chains` their hashes so far.
        size_t num_active = 0;
        for (size_t i = 0; i < num_rows; ++i)
        {
            rows[num_active] = static_cast<UInt32>(i);
            chains[num_active] = hashes[i];
            num_active += sizes[i] != 0;
        }
        size_t position = 0;
        for (; num_active >= min_rows; ++position)
        {
            combine(chains.data(), [&](size_t j) { return element_hashes[starts[rows[j]] + position]; }, num_active);
            size_t num_left = 0;
            for (size_t j = 0; j < num_active; ++j)
            {
                const UInt32 row = rows[j];
                hashes[row] = chains[j];
                rows[num_left] = row;
                chains[num_left] = chains[j];
                num_left += sizes[row] > position + 1;
            }
            num_active = num_left;
        }
        for (size_t j = 0; j < num_active; ++j)
        {
            const UInt32 row = rows[j];
            T hash = chains[j];
            for (size_t e = starts[row] + position; e < starts[row] + sizes[row]; ++e)
                hash = combineOne(hash, element_hashes[e]);
            hashes[row] = hash;
        }
    }
}

}

void sipHash64PaddedStrings(const char * chars, const UInt64 * offsets, size_t num_rows, UInt64 * hashes)
{
    UInt128 hashes128[stack_rows];
    for (size_t begin = 0; begin < num_rows; begin += stack_rows)
    {
        const size_t rows = std::min(num_rows - begin, stack_rows);
        sipHash128PaddedStrings(chars, offsets + begin, rows, hashes128);
        fold(hashes128, rows, hashes + begin);
    }
}

void sipHash64PaddedFixedStrings(const char * chars, size_t n, size_t num_rows, UInt64 * hashes)
{
    UInt128 hashes128[stack_rows];
    for (size_t begin = 0; begin < num_rows; begin += stack_rows)
    {
        const size_t rows = std::min(num_rows - begin, stack_rows);
        sipHash128PaddedFixedStrings(chars + begin * n, n, rows, hashes128);
        fold(hashes128, rows, hashes + begin);
    }
}

void sipHash128Combine(UInt128 * hashes, const UInt128 * rhs, size_t num_rows)
{
    combine(hashes, [rhs](size_t i) { return rhs[i]; }, num_rows);
}

void sipHash128CombineWith(UInt128 * hashes, UInt128 rhs, size_t num_rows)
{
    combine(hashes, [rhs](size_t) { return rhs; }, num_rows);
}

void sipHash64Combine(UInt64 * hashes, const UInt64 * rhs, size_t num_rows)
{
    combine(hashes, [rhs](size_t i) { return rhs[i]; }, num_rows);
}

void sipHash64CombineWith(UInt64 * hashes, UInt64 rhs, size_t num_rows)
{
    combine(hashes, [rhs](size_t) { return rhs; }, num_rows);
}

void sipHash128CombineArrays(UInt128 * hashes, const UInt128 * element_hashes, const UInt64 * offsets, size_t num_rows)
{
    combineArrays(hashes, element_hashes, offsets, num_rows);
}

void sipHash64CombineArrays(UInt64 * hashes, const UInt64 * element_hashes, const UInt64 * offsets, size_t num_rows)
{
    combineArrays(hashes, element_hashes, offsets, num_rows);
}
