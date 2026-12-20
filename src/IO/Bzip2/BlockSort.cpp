#include <IO/Bzip2/BlockSort.h>
#include <IO/Bzip2/Bzip2Common.h>

#include <algorithm>
#include <bit>
#include <cstring>


/** The Burrows-Wheeler transform by suffix sorting.
  *
  * bzip2 sorts the rotations of a block, and a suffix array gives the order of the suffixes.
  * The two orders differ when a suffix is a prefix of another suffix: the comparison of the rotations goes on
  * from the beginning of the block. But they are the same if the block is a Lyndon word, that is,
  * if it is strictly smaller than all its other rotations: a Lyndon word is smaller than all its proper suffixes
  * and no proper suffix of it is its prefix, so if a suffix `u` is a prefix of a suffix `uv`, then the rotations
  * `u...` and `uv...` differ at the first place after `u` where the block differs from a proper suffix of itself,
  * and the block is the smaller one there, which gives the same order as for the suffixes.
  * Every string that is not a repetition of a shorter string has exactly one rotation that is a Lyndon word,
  * the smallest one. The sorted matrix of the rotations does not depend on the rotation we start from,
  * so the block is rotated to its smallest rotation first, and the row of the original block is found afterwards.
  *
  * A repetition of a shorter string (`abcabcabc`) has groups of equal rotations.
  * The rotations of one period are sorted, and every row is repeated.
  *
  * The suffix array is built by the SA-IS algorithm (Ge Nong, Sen Zhang, Wai Hong Chan,
  * "Linear Suffix Array Construction by Almost Pure Induced-Sorting", 2009), in the formulation that is known
  * from the libraries sais-lite by Yuta Mori and libsais by Ilya Grebnov. In short:
  *
  * - A suffix is of the type S if it is smaller than the next suffix, and of the type L if it is larger.
  *   The end of the string is a virtual character that is smaller than all others, so the last suffix is of the type L.
  *   In the suffix array, the suffixes that start with the same character are together (a bucket),
  *   and all L suffixes of a bucket are before all S suffixes.
  * - A suffix of the type S that follows a suffix of the type L is called LMS (leftmost S). At most a half of all
  *   suffixes are LMS. If the order of the LMS suffixes is known, the order of the rest is induced from it in two
  *   passes over the suffix array: the first one, from the left to the right, puts every L suffix to the next free
  *   place at the start of its bucket when the suffix that follows it in the text is met; the second one,
  *   from the right to the left, does the same for the S suffixes and the ends of the buckets.
  * - To sort the LMS suffixes, the same two passes are run from the LMS suffixes in an arbitrary order.
  *   This sorts the substrings between the adjacent LMS positions. Equal substrings get equal names,
  *   the names in the order of the text make a string that is at most half as long, and the order of its suffixes
  *   is the order of the LMS suffixes. If the names are not unique, it is sorted by the same algorithm recursively.
  *
  * An element of the array during a pass is the position of a suffix; it is positive if the suffix before it
  * in the text has to be induced in this pass, and it is inverted bitwise otherwise.
  */
namespace DB::Bzip2
{

namespace
{

template <typename Char>
NO_INLINE void countCharacters(const Char * text, Int32 * counts, Int32 size, Int32 alphabet_size)
{
    memset(counts, 0, sizeof(Int32) * alphabet_size);
    for (Int32 i = 0; i < size; ++i)
        ++counts[text[i]];
}

/// Both functions can work in place.
void bucketStarts(const Int32 * counts, Int32 * buckets, Int32 alphabet_size)
{
    Int32 sum = 0;
    for (Int32 i = 0; i < alphabet_size; ++i)
    {
        const Int32 count = counts[i];
        buckets[i] = sum;
        sum += count;
    }
}

void bucketEnds(const Int32 * counts, Int32 * buckets, Int32 alphabet_size)
{
    Int32 sum = 0;
    for (Int32 i = 0; i < alphabet_size; ++i)
    {
        sum += counts[i];
        buckets[i] = sum;
    }
}

/// Calls the function for every LMS position and its character, from the last position to the first one.
template <typename Char, typename Function>
ALWAYS_INLINE inline void forEachLMSBackwards(const Char * text, Int32 size, Function && function)
{
    Int32 i = size - 1;
    Char next = text[i];
    --i;
    /// The suffixes of the type L at the end.
    while (i >= 0 && text[i] >= next)
    {
        next = text[i];
        --i;
    }
    while (i >= 0)
    {
        /// The suffixes of the type S.
        do
        {
            next = text[i];
            --i;
        } while (i >= 0 && text[i] <= next);
        if (i < 0)
            break;

        function(i + 1, next);

        /// The suffixes of the type L.
        do
        {
            next = text[i];
            --i;
        } while (i >= 0 && text[i] >= next);
    }
}

#if defined(BZIP2_USE_SSSE3) || defined(BZIP2_USE_NEON)

/// Compares each of 64 bytes with the next one: the bit `i` of the results is for the bytes `i` and `i + 1`.
ALWAYS_INLINE inline void compareBytesWithNext(const uint8_t * data, UInt64 & less, UInt64 & equal)
{
#if defined(BZIP2_USE_SSSE3)
    less = 0;
    equal = 0;
    for (size_t i = 0; i < 4; ++i)
    {
        const __m128i current = _mm_loadu_si128(reinterpret_cast<const __m128i *>(data + 16 * i));
        const __m128i next = _mm_loadu_si128(reinterpret_cast<const __m128i *>(data + 16 * i + 1));
        const UInt32 greater_or_equal = static_cast<UInt32>(_mm_movemask_epi8(_mm_cmpeq_epi8(_mm_max_epu8(current, next), current)));
        less |= static_cast<UInt64>(~greater_or_equal & 0xFFFF) << (16 * i);
        equal |= static_cast<UInt64>(static_cast<UInt32>(_mm_movemask_epi8(_mm_cmpeq_epi8(current, next)))) << (16 * i);
    }
#else
    static constexpr uint8_t bits[16] = {1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128};
    const uint8x16_t bit_of_byte = vld1q_u8(bits);

    uint8x16_t less_parts[4];
    uint8x16_t equal_parts[4];
    for (size_t i = 0; i < 4; ++i)
    {
        const uint8x16_t current = vld1q_u8(data + 16 * i);
        const uint8x16_t next = vld1q_u8(data + 16 * i + 1);
        less_parts[i] = vandq_u8(vcltq_u8(current, next), bit_of_byte);
        equal_parts[i] = vandq_u8(vceqq_u8(current, next), bit_of_byte);
    }

    /// Every pairwise addition puts the bits of two adjacent bytes together.
    auto toMask = [](const uint8x16_t * parts) ALWAYS_INLINE
    {
        uint8x16_t sum = vpaddq_u8(vpaddq_u8(parts[0], parts[1]), vpaddq_u8(parts[2], parts[3]));
        sum = vpaddq_u8(sum, sum);
        return vgetq_lane_u64(vreinterpretq_u64_u8(sum), 0);
    };
    less = toMask(less_parts);
    equal = toMask(equal_parts);
#endif
}

#endif

/** Writes the LMS positions, from the last one to the first one, to `dst[0]`, `dst[step]`, `dst[2 * step]` and so on.
  * Returns their number. One more element after the last one is overwritten with garbage.
  *
  * The types of the suffixes depend on the data in an unpredictable way, so there are no branches on them.
  * For bytes, the types of 64 suffixes are found at once from the masks of the comparisons of every byte with
  * the next one: a suffix is of the type S if its first byte is less than the next one, or if they are equal and
  * the next suffix is of the type S, so a type is carried through a run of equal bytes as a carry is carried
  * through a run of ones by an addition.
  * For the rest, every position is stored, and the place for the next one moves only after an LMS position.
  */
template <typename Char>
NO_INLINE Int32 collectLMSBackwards(const Char * text, Int32 size, Int32 * dst, ptrdiff_t step)
{
    Int32 * out = dst;
    Int32 i = size - 2;
    UInt32 next_is_s = 0;

#if defined(BZIP2_USE_SSSE3) || defined(BZIP2_USE_NEON)
    if constexpr (sizeof(Char) == 1)
    {
        /// The suffixes from `i - 63` to `i`. The bit `k` of the masks is for the position `i - k`,
        /// so that a type depends on the type in the lower bit.
        while (i >= 63)
        {
            UInt64 less = 0;
            UInt64 equal = 0;
            compareBytesWithNext(reinterpret_cast<const uint8_t *>(text) + i - 63, less, equal);
            less = __builtin_bitreverse64(less);
            equal = __builtin_bitreverse64(equal);

            /// The starts of the runs of equal bytes that are after a suffix of the type S.
            const UInt64 starts = ((less << 1) | next_is_s) & equal;
            UInt64 sum = 0;
            __builtin_add_overflow(starts, equal, &sum);
            const UInt64 is_s = less | (((sum ^ equal) | starts) & equal);

            /// The position after this piece is LMS if it is of the type S and the last position of the piece is not.
            *out = i + 1;
            out += (next_is_s & ~is_s & 1) ? step : 0;

            /// The type of the position before the piece is not known yet.
            UInt64 lms = is_s & ~(is_s >> 1) & ~(1ULL << 63);
            while (lms)
            {
                *out = i - std::countr_zero(lms);
                out += step;
                lms &= lms - 1;
            }

            next_is_s = static_cast<UInt32>(is_s >> 63);
            i -= 64;
        }
    }
#endif

    Char next = text[i + 1];
    for (; i >= 0; --i)
    {
        const Char c = text[i];
        const UInt32 is_s = static_cast<UInt32>(c < next) | (static_cast<UInt32>(c == next) & next_is_s);
        *out = i + 1;
        out += (next_is_s & ~is_s) ? step : 0;
        next = c;
        next_is_s = is_s;
    }
    return static_cast<Int32>((out - dst) / step);
}

template <typename Char>
ALWAYS_INLINE inline bool equalSubstrings(const Char * lhs, const Char * rhs, Int32 length)
{
    if constexpr (sizeof(Char) == 1)
    {
        /// There are always eight bytes to read after any position of a block.
        if (length <= 8)
        {
            const UInt64 diff = unalignedLoadLittleEndian<UInt64>(lhs) ^ unalignedLoadLittleEndian<UInt64>(rhs);
            return (diff << (64 - 8 * length)) == 0;
        }
        return memcmp(lhs, rhs, length) == 0;
    }
    else
    {
        for (Int32 i = 0; i < length; ++i)
            if (lhs[i] != rhs[i])
                return false;
        return true;
    }
}

/// The passes that sort the LMS substrings. They leave only what is needed for the next step in the array.
template <typename Char>
NO_INLINE void induceSubstringsL(const Char * text, Int32 * suffixes, Int32 * buckets, Int32 size)
{
    {
        /// The suffix before the virtual end of the string.
        const Int32 pos = size - 1;
        const Char c = text[pos];
        const Int32 slot = buckets[c];
        ++buckets[c];
        suffixes[slot] = (pos > 0 && text[pos - 1] < c) ? ~pos : pos;
    }

    for (Int32 i = 0; i < size; ++i)
    {
        const Int32 value = suffixes[i];
        if (value > 0)
        {
            suffixes[i] = 0;
            const Int32 pos = value - 1;
            const Char c = text[pos];
            const Int32 slot = buckets[c];
            ++buckets[c];
            suffixes[slot] = (pos > 0 && text[pos - 1] < c) ? ~pos : pos;
        }
        else if (value < 0)
        {
            /// A suffix of the type L before which there is a suffix of the type S: it is for the next pass.
            suffixes[i] = ~value;
        }
    }
}

/// After it, the LMS positions are in the array, inverted bitwise, in the order of their substrings; the rest is zeros.
template <typename Char>
NO_INLINE void induceSubstringsS(const Char * text, Int32 * suffixes, Int32 * buckets, Int32 size)
{
    for (Int32 i = size - 1; i >= 0; --i)
    {
        const Int32 value = suffixes[i];
        if (value > 0)
        {
            suffixes[i] = 0;
            const Int32 pos = value - 1;
            const Char c = text[pos];
            Int32 induced = 0;
            if (pos > 0)
                induced = text[pos - 1] > c ? ~pos : pos;
            --buckets[c];
            suffixes[buckets[c]] = induced;
        }
    }
}

/** The passes that make the suffix array from the sorted LMS suffixes.
  * If `last_column` is not null, the character before every suffix is written there at the place of the suffix:
  * it is read anyway to find the type of the previous suffix. The character before the first suffix is the last one.
  */
template <typename Char>
NO_INLINE void induceSuffixesL(const Char * text, Int32 * suffixes, Int32 * buckets, Int32 size, uint8_t * last_column)
{
    {
        const Int32 pos = size - 1;
        const Char c = text[pos];
        const Char prev = text[pos > 0 ? pos - 1 : size - 1];
        const Int32 slot = buckets[c];
        ++buckets[c];
        suffixes[slot] = (pos > 0 && prev < c) ? ~pos : pos;
        if (last_column)
            last_column[slot] = static_cast<uint8_t>(prev);
    }

    for (Int32 i = 0; i < size; ++i)
    {
        const Int32 value = suffixes[i];
        suffixes[i] = ~value;
        if (value > 0)
        {
            const Int32 pos = value - 1;
            const Char c = text[pos];
            const Char prev = text[pos > 0 ? pos - 1 : size - 1];
            const Int32 slot = buckets[c];
            ++buckets[c];
            suffixes[slot] = (pos > 0 && prev < c) ? ~pos : pos;
            if (last_column)
                last_column[slot] = static_cast<uint8_t>(prev);
        }
    }
}

template <typename Char>
NO_INLINE void induceSuffixesS(const Char * text, Int32 * suffixes, Int32 * buckets, Int32 size, uint8_t * last_column)
{
    for (Int32 i = size - 1; i >= 0; --i)
    {
        const Int32 value = suffixes[i];
        if (value > 0)
        {
            const Int32 pos = value - 1;
            const Char c = text[pos];
            const Char prev = text[pos > 0 ? pos - 1 : size - 1];
            --buckets[c];
            const Int32 slot = buckets[c];
            suffixes[slot] = (pos == 0 || prev > c) ? ~pos : pos;
            if (last_column)
                last_column[slot] = static_cast<uint8_t>(prev);
        }
        else
        {
            suffixes[i] = ~value;
        }
    }
}

/** Sorts the suffixes of the text of at least one character. The characters are less than `alphabet_size`.
  * `counts` and `buckets` have `alphabet_size` elements; they can be the same array, then the characters are counted
  * again before every pass. `bucket_space` is the memory for the positions of the LMS suffixes and for the buckets
  * of the recursion, it has to have at least `size / 2 + 1` elements; `buckets` can be in it.
  */
template <typename Char>
void sortSuffixes(
    const Char * text, Int32 * suffixes, Int32 size, Int32 alphabet_size, Int32 * counts, Int32 * buckets, Int32 * bucket_space,
    uint8_t * last_column = nullptr)
{
    const bool count_again = counts == buckets;
    const bool buckets_in_bucket_space = buckets == bucket_space;

    countCharacters(text, counts, size, alphabet_size);
    bucketEnds(counts, buckets, alphabet_size);
    memset(suffixes, 0, sizeof(Int32) * size);

    /// The LMS suffixes are put to the ends of their buckets.
    Int32 num_lms = 0;
    Int32 last_lms = 0;
    if (buckets_in_bucket_space)
    {
        forEachLMSBackwards(text, size, [&](Int32 pos, Char c)
        {
            --buckets[c];
            suffixes[buckets[c]] = pos;
            last_lms = pos;
            ++num_lms;
        });
    }
    else
    {
        num_lms = collectLMSBackwards(text, size, bucket_space, 1);
        for (Int32 i = 0; i < num_lms; ++i)
        {
            const Int32 pos = bucket_space[i];
            const Char c = text[pos];
            --buckets[c];
            suffixes[buckets[c]] = pos;
        }
        if (num_lms)
            last_lms = bucket_space[num_lms - 1];
    }

    if (num_lms > 1)
    {
        if (count_again)
            countCharacters(text, counts, size, alphabet_size);
        bucketStarts(counts, buckets, alphabet_size);
        induceSubstringsL(text, suffixes, buckets, size);

        if (count_again)
            countCharacters(text, counts, size, alphabet_size);
        bucketEnds(counts, buckets, alphabet_size);
        induceSubstringsS(text, suffixes, buckets, size);

        /// The LMS positions in the order of their substrings go to the beginning. The element is written
        /// in any case, and it is left there only if it is an LMS position.
        Int32 count = 0;
        for (Int32 i = 0; i < size; ++i)
        {
            const Int32 value = suffixes[i];
            suffixes[count] = ~value;
            count += value < 0;
        }
        memset(suffixes + num_lms, 0, sizeof(Int32) * (size - num_lms));

        /** The names of the substrings. The LMS positions are at least two apart, so a half of a position
          * is an index in the free part of the array: first the length of the substring is there, then its name.
          * The length includes the LMS position where the substring ends; the last substring ends
          * with the virtual end of the string, so it is not equal to any other one.
          */
        Int32 * const names = suffixes + num_lms;
        if (buckets_in_bucket_space)
            collectLMSBackwards(text, size, bucket_space, 1);
        {
            Int32 next_lms = size;
            for (Int32 i = 0; i < num_lms; ++i)
            {
                const Int32 pos = bucket_space[i];
                names[pos >> 1] = next_lms - pos + 1;
                next_lms = pos;
            }
        }

        Int32 num_names = 0;
        Int32 prev_pos = 0;
        Int32 prev_length = 0;
        for (Int32 i = 0; i < num_lms; ++i)
        {
            const Int32 pos = suffixes[i];
            const Int32 length = names[pos >> 1];
            const bool is_same = length == prev_length && pos + length <= size && prev_pos + length <= size
                && equalSubstrings(text + pos, text + prev_pos, length);
            num_names += !is_same;
            prev_pos = pos;
            prev_length = length;
            names[pos >> 1] = num_names;
        }

        if (num_names < num_lms)
        {
            /// The string of the names is put to the end of the array, and its suffix array is built at the beginning.
            Int32 * const reduced_text = suffixes + size - num_lms;
            Int32 dst = size - 1;
            for (Int32 i = num_lms + ((size - 1) >> 1); i >= num_lms; --i)
            {
                const Int32 name = suffixes[i];
                suffixes[dst] = name - 1;
                dst -= name != 0;
            }

            /// The counts of the characters of the recursion are kept in the free middle of the array if they fit there.
            Int32 * const reduced_counts = num_names <= size - 2 * num_lms ? suffixes + num_lms : bucket_space;
            sortSuffixes<Int32>(reduced_text, suffixes, num_lms, num_names, reduced_counts, bucket_space, bucket_space);

            /// The suffixes of the string of the names are replaced with the LMS positions.
            collectLMSBackwards(text, size, suffixes + size - 1, -1);
            for (Int32 i = 0; i < num_lms; ++i)
                suffixes[i] = reduced_text[suffixes[i]];
        }
    }
    else if (num_lms == 1)
    {
        suffixes[0] = last_lms;
    }

    /// Now the sorted LMS suffixes are at the beginning of the array. They go to the ends of their buckets.
    memset(suffixes + num_lms, 0, sizeof(Int32) * (size - num_lms));
    if (count_again)
        countCharacters(text, counts, size, alphabet_size);
    bucketEnds(counts, buckets, alphabet_size);
    for (Int32 i = num_lms - 1; i >= 0; --i)
    {
        const Int32 pos = suffixes[i];
        suffixes[i] = 0;
        const Char c = text[pos];
        --buckets[c];
        suffixes[buckets[c]] = pos;
    }

    if (count_again)
        countCharacters(text, counts, size, alphabet_size);
    bucketStarts(counts, buckets, alphabet_size);
    induceSuffixesL(text, suffixes, buckets, size, last_column);

    if (count_again)
        countCharacters(text, counts, size, alphabet_size);
    bucketEnds(counts, buckets, alphabet_size);
    induceSuffixesS(text, suffixes, buckets, size, last_column);
}

/// The length of the common prefix of two rotations of the data, at most `size`.
NO_INLINE UInt32 commonPrefixOfRotations(const UInt8 * data, UInt32 size, UInt32 first, UInt32 second)
{
    UInt32 length = 0;
    while (length < size)
    {
        UInt32 pos1 = first + length;
        if (pos1 >= size)
            pos1 -= size;
        UInt32 pos2 = second + length;
        if (pos2 >= size)
            pos2 -= size;

        /// The piece up to the place where one of the rotations wraps around.
        const UInt32 piece = std::min({size - length, size - pos1, size - pos2});
        UInt32 i = 0;
        for (; i + 8 <= piece; i += 8)
        {
            const UInt64 diff = unalignedLoadLittleEndian<UInt64>(data + pos1 + i) ^ unalignedLoadLittleEndian<UInt64>(data + pos2 + i);
            if (diff)
                return length + i + (static_cast<UInt32>(std::countr_zero(diff)) >> 3);
        }
        for (; i < piece; ++i)
            if (data[pos1 + i] != data[pos2 + i])
                return length + i;
        length += piece;
    }
    return size;
}

/** Finds the start of the smallest rotation of the data.
  * If the data is a repetition of a shorter string, `period` is set to a length of the repeated string
  * (the caller looks for the shortest one by calling the function again); otherwise, it is set to `size`.
  * `candidates` is a scratch array of `size / 2 + 1` elements.
  *
  * The smallest rotation starts with the longest run of the smallest byte, so only the starts of such runs
  * are compared. If two rotations have a common prefix of `k` bytes and the first one is smaller, then
  * the `k` rotations that start after the second one are larger than the ones that start after the first one,
  * and none of them is the smallest: this bounds the total number of the compared bytes by the size of the data.
  */
NO_INLINE UInt32 findSmallestRotation(const UInt8 * data, UInt32 size, UInt32 * candidates, UInt32 & period)
{
    period = size;
    if (size == 1)
        return 0;

    const UInt8 min_byte = *std::min_element(data, data + size);

    UInt32 base = 0;
    while (base < size && data[base] == min_byte)
        ++base;
    if (base == size)
    {
        period = 1;
        return 0;
    }

    /// The offsets are counted from the byte after `base`, so that a run of the smallest byte does not wrap around.
    auto position = [&](UInt32 offset)
    {
        const UInt32 pos = base + 1 + offset;
        return pos >= size ? pos - size : pos;
    };

    UInt32 num_candidates = 0;
    UInt32 longest_run = 0;
    auto addRun = [&](UInt32 offset, UInt32 run)
    {
        if (run > longest_run)
        {
            longest_run = run;
            num_candidates = 0;
        }
        if (run == longest_run)
        {
            candidates[num_candidates] = offset;
            ++num_candidates;
        }
    };

    /// The bytes before `base` are a run that continues the run at the end of the data, if there is one.
    const UInt8 * const begin = data + base + 1;
    const UInt8 * const end = data + size;
    /// If the smallest byte is rare, its occurrences are searched for with the vectorized function.
    const bool is_rare = static_cast<size_t>(std::count(data, end, min_byte)) * 8 < size;
    bool has_run_at_end = false;
    for (const UInt8 * pos = begin; pos < end;)
    {
        if (is_rare)
        {
            pos = static_cast<const UInt8 *>(memchr(pos, min_byte, end - pos));
            if (!pos)
                break;
        }
        else
        {
            while (pos < end && *pos != min_byte)
                ++pos;
            if (pos == end)
                break;
        }

        const UInt8 * const run_start = pos;
        do
            ++pos;
        while (pos < end && *pos == min_byte);

        UInt32 run = static_cast<UInt32>(pos - run_start);
        if (pos == end)
        {
            run += base;
            has_run_at_end = true;
        }
        addRun(static_cast<UInt32>(run_start - begin), run);
    }
    if (!has_run_at_end && base > 0)
        addRun(static_cast<UInt32>(end - begin), base);

    UInt32 best = candidates[0];
    UInt32 i = 1;
    while (i < num_candidates)
    {
        UInt32 other = candidates[i];
        const UInt32 best_pos = position(best);
        const UInt32 other_pos = position(other);
        const UInt32 common = commonPrefixOfRotations(data, size, best_pos, other_pos);
        if (common == size)
        {
            period = other - best;
            break;
        }

        UInt32 best_diff = best_pos + common;
        if (best_diff >= size)
            best_diff -= size;
        UInt32 other_diff = other_pos + common;
        if (other_diff >= size)
            other_diff -= size;

        if (data[best_diff] < data[other_diff])
        {
            const UInt32 limit = other + common;
            ++i;
            while (i < num_candidates && candidates[i] <= limit)
                ++i;
        }
        else
        {
            const UInt32 limit = best + common;
            if (other <= limit)
            {
                ++i;
                while (i < num_candidates && candidates[i] <= limit)
                    ++i;
                /// It cannot be that there are no more candidates: the smallest rotation is never skipped.
                if (i == num_candidates)
                    break;
                other = candidates[i];
            }
            best = other;
            ++i;
        }
    }

    return position(best);
}

}


UInt32 blockSort(UInt8 * block, UInt32 size, Int32 * workspace)
{
    /// The block is rotated to its smallest rotation, and the shortest repeated string is found.
    UInt32 length = size;
    UInt32 rotation = 0;
    while (true)
    {
        UInt32 period = 0;
        const UInt32 start = findSmallestRotation(block, length, reinterpret_cast<UInt32 *>(workspace), period);
        if (start)
        {
            /// The block is a repetition of its first `length` bytes, so this rotates every repetition.
            memcpy(workspace, block, start);
            memmove(block, block + start, size - start);
            memcpy(block + size - start, workspace, start);
            rotation += start;
        }
        if (period == length)
            break;
        length = period;
    }
    rotation %= size;

    /// The position where the original block starts in the rotated block; in its first repetition, if there are many.
    const UInt32 original_pos = (rotation ? size - rotation : 0) % length;
    const UInt32 repetitions = size / length;

    /// The last column is written by the last passes of the sorting to the memory after the suffix array,
    /// which is free at that time.
    uint8_t * const last_column = reinterpret_cast<uint8_t *>(workspace + size);
    if (length == 1)
    {
        memset(last_column, static_cast<uint8_t>(block[0]), size);
        return size - 1;
    }

    Int32 counts[256];
    Int32 buckets[256];
    Int32 * const suffixes = workspace;
    const Int32 n = static_cast<Int32>(length);
    uint8_t * const period_column = reinterpret_cast<uint8_t *>(workspace + n);
    sortSuffixes<UInt8>(block, suffixes, n, 256, counts, buckets, suffixes + n, period_column);

    UInt32 original_row = 0;
    for (Int32 i = 0; i < n; ++i)
        original_row = static_cast<UInt32>(suffixes[i]) == original_pos ? static_cast<UInt32>(i) : original_row;

    if (repetitions > 1)
    {
        /// Every row is repeated. Any of the equal rows can be taken for the row of the original block.
        /// It is the last one, because this is what libbzip2 gives in most cases (not always: it depends on its sorting).
        /// The column of one repetition is moved out of the way first, to the place of the suffix array.
        uint8_t * const saved_column = reinterpret_cast<uint8_t *>(workspace);
        memcpy(saved_column, period_column, length);
        for (UInt32 i = 0; i < length; ++i)
            memset(last_column + static_cast<size_t>(i) * repetitions, saved_column[i], repetitions);
        original_row = original_row * repetitions + repetitions - 1;
    }

    return original_row;
}

}
