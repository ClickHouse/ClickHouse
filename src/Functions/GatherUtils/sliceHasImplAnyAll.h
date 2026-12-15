#pragma once

#include <Functions/GatherUtils/GatherUtils.h>
#include <Functions/GatherUtils/Slices.h>
#include <Functions/GatherUtils/sliceEqualElements.h>
#include <base/defines.h>
#include <base/simd.h>

#include <cstring>
#include <type_traits>
#include <utility>

namespace DB::GatherUtils
{

template <typename T>
constexpr bool is_integral_slice = false;

template <typename T>
requires std::is_integral_v<T>
constexpr bool is_integral_slice<NumericArraySlice<T>> = true;

/// Comparison results are accumulated in this view of the same bits, so that the tests below lower to a single `vptest`
/// on x86. Other spellings were slower: `reduce_and` over 1-byte lanes is a shuffle tree, and `reduce_max` over 4-byte
/// lanes narrows 8-byte masks with extra shuffles and blends in every test.
template <size_t bytes>
using SearchMask = UInt64VectorType<bytes / sizeof(UInt64)>;

template <typename Mask>
ALWAYS_INLINE bool anyLaneSet(const Mask & mask)
{
    return __builtin_reduce_or(mask) != 0;
}

template <typename Mask>
ALWAYS_INLINE bool allLanesSet(const Mask & mask)
{
    return __builtin_reduce_and(mask) == ~0ULL;
}

/// All ones in the lanes that are not zero. Not `SIMD::nonZero`: its `bool` lanes, returned from a function, made x86 rebuild
/// them from a bit mask (`vmovmskpd`, then `vpinsrb` per lane).
template <typename Vector>
ALWAYS_INLINE Vector nonZeroLanes(const Vector & vector)
{
    Vector lanes;
    SIMD::maskToLanes(__builtin_convertvector(vector, BoolVectorType<SIMD::lanes<Vector>>), lanes);
    return lanes;
}

template <typename Vector>
ALWAYS_INLINE Vector equalLanes(const Vector & lhs, const Vector & rhs)
{
    return ~nonZeroLanes(Vector(lhs ^ rhs));
}

inline ALWAYS_INLINE bool hasNull(const UInt8 * null_map, size_t null_map_size)
{
    if (null_map == nullptr)
        return false;

    /// Tests 64 bytes at a time and stops at the first block with a null. An exit per byte made this a scalar loop, which
    /// took a fifth of `hasAll` on a `Nullable` array without nulls; reading the whole map made `hasAny` linear even when
    /// both arrays start with a null and the result is already known.
    size_t i = 0;
    for (; i + 64 <= null_map_size; i += 64)
    {
        SearchMask<32> low;
        SearchMask<32> high;
        SIMD::load(low, null_map + i);
        SIMD::load(high, null_map + i + sizeof(low));
        if (anyLaneSet(low | high))
            return true;
    }

    UInt8 any_null = 0;
    for (; i < null_map_size; ++i)
        any_null |= null_map[i];
    return any_null != 0;
}

/// Searches `value` in blocks of 128 bytes. A block is a few whole-vector comparisons and one test of the combined mask,
/// so the search exits early without a branch per element. A 32-byte vector is one AVX2 register or two NEON registers.
///
/// On AArch64, long slices of 4 and 8-byte elements are searched in chunks of 512 bytes by a plain loop instead, which the
/// compiler unrolls to 8 or 16 NEON comparisons per iteration.
template <bool has_null_map, typename T>
ALWAYS_INLINE bool sliceContains(const NumericArraySlice<T> & slice, const UInt8 * null_map, T value)
{
    static constexpr size_t lanes = 32 / sizeof(T);
    using Vector = VectorType<T, lanes>;
    using NullBytes = UInt8VectorType<lanes>;
    static constexpr size_t block_size = 4 * lanes;

    /// Filled lane by lane because comparing with the scalar directly is an implicit conversion that `-Wcharacter-conversion`
    /// rejects for `char8_t`, which is `UInt8`. It compiles to the same broadcast.
    Vector needle{};
    Vector significant_lanes{};
    for (size_t lane = 0; lane < lanes; ++lane)
    {
        needle[lane] = value;
        significant_lanes[lane] = static_cast<T>(sizeof(T) == 1 ? ~0ULL : ~0xFFULL);
    }
    const auto significant = __builtin_bit_cast(SearchMask<32>, significant_lanes);

    /// Without `ALWAYS_INLINE` the lambdas can stay a call in the probe of `sliceHasAllBytes`.
    auto vector_matches = [&](size_t begin) ALWAYS_INLINE
    {
        Vector elements;
        /// `memcpy` from `const T *` rather than `SIMD::load`: it keeps the alignment of `T` for targets without fast
        /// unaligned loads.
        memcpy(&elements, slice.data + begin, sizeof(elements));
        auto equal = equalLanes(elements, needle);
        if constexpr (has_null_map)
        {
            NullBytes nulls;
            SIMD::load(nulls, null_map + begin);
            /// Subtracting one turns the flags into masks; comparing them with zero instead made x86 narrow the 8-byte
            /// comparison results to 4 bytes with two extra shuffles per vector. A null-map byte can be any nonzero value
            /// (`if` uses its condition), so a null lane keeps at most its low byte, which `significant` excludes.
            if constexpr (sizeof(T) == 1)
                equal &= ~__builtin_bit_cast(Vector, nonZeroLanes(nulls));
            else
                equal &= __builtin_convertvector(nulls, decltype(equal)) - 1;
        }
        return __builtin_bit_cast(SearchMask<32>, equal);
    };

    auto vector_contains = [&](size_t begin) ALWAYS_INLINE { return anyLaneSet(vector_matches(begin) & significant); };

    auto block_contains = [&](size_t begin) ALWAYS_INLINE
    {
        SearchMask<32> found{};
        /// The loop counts from zero so that its trip count is a constant and it is fully unrolled. With `begin + block_size`
        /// as the bound, the compiler cannot rule out an overflow and on AArch64 rebuilt the mask lane by lane.
        for (size_t offset = 0; offset < block_size; offset += lanes)
            found |= vector_matches(begin + offset);
        return anyLaneSet(found & significant);
    };

#if defined(__aarch64__)
    if constexpr (sizeof(T) >= 4)
    {
        /// Larger chunks were not faster and do more work when the value is near the front.
        static constexpr size_t chunk = 512 / sizeof(T);
        auto chunk_contains = [&](size_t begin) ALWAYS_INLINE
        {
            bool found = false;
            /// Debug builds and sanitizer instrumentation of the loads prevent vectorization, and a requested but failed one is
            /// an error (`-Wpass-failed`).
#if !defined(DEBUG_OR_SANITIZER_BUILD)
#pragma clang loop vectorize(enable) vectorize_width(16) interleave_count(2)
#endif
            for (size_t i = begin; i < begin + chunk; ++i)
                found |= (slice.data[i] == value) & (!has_null_map || !null_map[i]);
            return found;
        };

        if (slice.size >= lanes + chunk)
        {
            if (vector_contains(0))
                return true;

            size_t i = lanes;
            for (; i + chunk <= slice.size; i += chunk)
            {
                if (chunk_contains(i))
                    return true;
            }

            /// The last chunk overlaps the previous one.
            return i < slice.size && chunk_contains(slice.size - chunk);
        }
    }
#endif

    if (slice.size < lanes)
    {
        bool found = false;
        for (size_t i = 0; i < slice.size; ++i)
            found |= (slice.data[i] == value) & (!has_null_map || !null_map[i]);
        return found;
    }

    /// A value near the front is common (tag and id lists), and a whole block would be compared before it could be found.
    if (vector_contains(0))
        return true;

    /// One test per vector; the last vector overlaps the previous one, checking an element twice does not change the result.
    size_t i = lanes;
    if (slice.size < block_size)
    {
        for (; i + lanes <= slice.size; i += lanes)
        {
            if (vector_contains(i))
                return true;
        }
        return i < slice.size && vector_contains(slice.size - lanes);
    }

#if defined(__aarch64__)
    /// Opaque start: otherwise the index reuses the register of the test above and every block load waits for that test.
    __asm__("" : "+r"(i));
#endif
    for (; i + block_size <= slice.size; i += block_size)
    {
        if (block_contains(i))
            return true;
    }

    /// The last block overlaps the previous one, possibly the first vector.
    return i < slice.size && block_contains(slice.size - block_size);
}

template <ArraySearchType search_type, bool has_first_null_map, typename T>
bool sliceHasIntegralImpl(const NumericArraySlice<T> & first, const NumericArraySlice<T> & second, const UInt8 * first_null_map, const UInt8 * second_null_map)
{
    for (size_t i = 0; i < second.size; ++i)
    {
        if (second_null_map && second_null_map[i])
            continue;

        const bool has = sliceContains<has_first_null_map>(first, first_null_map, second.data[i]);

        if (has && search_type == ArraySearchType::Any)
            return true;

        if (!has && search_type == ArraySearchType::All)
            return false;
    }

    return search_type == ArraySearchType::All;
}

template <size_t shift, typename Vector, size_t... lane>
ALWAYS_INLINE Vector rotateLanes(const Vector & vector, std::index_sequence<lane...>)
{
    return __builtin_shufflevector(vector, vector, ((lane + shift) % sizeof...(lane))...);
}

/// `hasAll` for 1-byte elements. Values repeat often, so `sliceContains` finds each one within a few elements and its fixed
/// cost per value dominates. Instead, compares 16 values of `second` at once with all 16 rotations of each 16 elements of
/// `first`, and exits when all 16 are found. The vectors are 16 bytes because a rotation within one is a single instruction
/// (`palignr` on x86, `ext` on NEON), while rotating a 32-byte AVX2 vector crosses its 128-bit halves.
template <bool has_first_null_map, typename T>
requires (sizeof(T) == 1)
bool sliceHasAllBytes(const NumericArraySlice<T> & first, const NumericArraySlice<T> & second, const UInt8 * first_null_map, const UInt8 * second_null_map)
{
    static constexpr size_t lanes = 16;
    using Vector = VectorType<T, lanes>;
    using NullBytes = UInt8x16;
    static constexpr auto lane_indices = std::make_index_sequence<lanes>{};

    chassert(first.size >= lanes && second.size >= lanes);

    /// Null elements of `first` are replaced with a non-null element of `first`, so they cannot match anything that is not
    /// there anyway. That is one blend per vector instead of masking each of the 16 rotations.
    Vector fillers{};
    if constexpr (has_first_null_map)
    {
        const UInt8 * non_null = static_cast<const UInt8 *>(memchr(first_null_map, 0, first.size));
        if (!non_null)
            return sliceHasIntegralImpl<ArraySearchType::All, true>(first, second, first_null_map, second_null_map);
        for (size_t lane = 0; lane < lanes; ++lane)
            fillers[lane] = first.data[non_null - first_null_map];
    }

    auto compare_with_rotations = [&](SearchMask<16> & found, const Vector & values, size_t begin) ALWAYS_INLINE
    {
        Vector elements;
        memcpy(&elements, first.data + begin, sizeof(elements));
        if constexpr (has_first_null_map)
        {
            NullBytes nulls;
            SIMD::load(nulls, first_null_map + begin);
            const auto null_lanes = __builtin_bit_cast(Vector, nonZeroLanes(nulls));
            elements = (elements & ~null_lanes) | (fillers & null_lanes);
        }
        /// The comparison masks are combined with an unsigned maximum, which is an OR for lanes that are 0 or 0xFF. With
        /// `|`, LLVM merged the 16 masks into booleans and rebuilt the bytes from them in every iteration (`psllw` and
        /// `pcmpgtb` on x86).
        using Bytes = UInt8x16;
        Bytes hits[lanes];
        [&]<size_t... shift>(std::index_sequence<shift...>) ALWAYS_INLINE
        {
            ((hits[shift] = __builtin_bit_cast(Bytes, equalLanes(values, rotateLanes<shift>(elements, lane_indices)))), ...);
        }(lane_indices);
        /// Combined as a tree: a chain of 16 dependent maximums limited AArch64 to one per `umax` latency.
        for (size_t width = lanes / 2; width > 0; width /= 2)
        {
            for (size_t i = 0; i < width; ++i)
                hits[i] = __builtin_elementwise_max(hits[i], hits[i + width]);
        }
        found = __builtin_bit_cast(SearchMask<16>, __builtin_elementwise_max(__builtin_bit_cast(Bytes, found), hits[0]));
    };

    auto group_found = [&](size_t begin) ALWAYS_INLINE
    {
        Vector values;
        memcpy(&values, second.data + begin, sizeof(values));

        /// Null values of `second` count as found: the caller has checked that `first` has a null.
        SearchMask<16> found{};
        if (second_null_map)
        {
            NullBytes nulls;
            SIMD::load(nulls, second_null_map + begin);
            found = __builtin_bit_cast(SearchMask<16>, nonZeroLanes(nulls));
        }

        size_t i = 0;
        for (; i + lanes <= first.size; i += lanes)
        {
            compare_with_rotations(found, values, i);
            if (allLanesSet(found))
                return true;
        }

        /// The last vector overlaps the previous one; checking an element twice does not change the result.
        if (i < first.size)
            compare_with_rotations(found, values, first.size - lanes);

        return allLanesSet(found);
    };

    /// When a value is missing, it is usually the first one, and `sliceContains` finds that faster than a group.
    if (!(second_null_map && second_null_map[0]) && !sliceContains<has_first_null_map>(first, first_null_map, second.data[0]))
        return false;

    size_t i = 0;
    for (; i + lanes <= second.size; i += lanes)
    {
        if (!group_found(i))
            return false;
    }

    /// The last group overlaps the previous one.
    return i == second.size || group_found(second.size - lanes);
}

template <ArraySearchType search_type, bool has_first_null_map, typename T>
bool sliceHasIntegral(const NumericArraySlice<T> & first, const NumericArraySlice<T> & second, const UInt8 * first_null_map, const UInt8 * second_null_map)
{
    if constexpr (search_type == ArraySearchType::All && sizeof(T) == 1)
    {
        if (first.size >= 16 && second.size >= 16)
            return sliceHasAllBytes<has_first_null_map>(first, second, first_null_map, second_null_map);
    }
    return sliceHasIntegralImpl<search_type, has_first_null_map>(first, second, first_null_map, second_null_map);
}

/// Methods to check if first array has elements from second array, overloaded for various combinations of types.
template <
    ArraySearchType search_type,
    typename FirstSliceType,
    typename SecondSliceType,
    typename IsEqual>
bool sliceHasImplAnyAll(const FirstSliceType & first, const SecondSliceType & second, const UInt8 * first_null_map, const UInt8 * second_null_map)
{
    const bool has_first_null_map = first_null_map != nullptr;
    const bool has_second_null_map = second_null_map != nullptr;

    const bool has_second_null = hasNull(second_null_map, second.size);
    if (has_second_null)
    {
        const bool has_first_null = hasNull(first_null_map, first.size);

        if (has_first_null && search_type == ArraySearchType::Any)
            return true;

        if (!has_first_null && search_type == ArraySearchType::All)
            return false;
    }

    if constexpr (std::is_same_v<FirstSliceType, SecondSliceType> && is_integral_slice<FirstSliceType>)
    {
        if (has_first_null_map)
            return sliceHasIntegral<search_type, true>(first, second, first_null_map, second_null_map);
        return sliceHasIntegral<search_type, false>(first, second, first_null_map, second_null_map);
    }

    for (size_t i = 0; i < second.size; ++i)
    {
        if (has_second_null_map && second_null_map[i])
            continue;

        bool has = false;

        for (size_t j = 0; j < first.size && !has; ++j)
        {
            if (has_first_null_map && first_null_map[j])
                continue;

            if (IsEqual{}(first, second, j, i))
            {
                has = true;
                break;
            }
        }

        if (has && search_type == ArraySearchType::Any)
            return true;

        if (!has && search_type == ArraySearchType::All)
            return false;
    }

    return search_type == ArraySearchType::All;
}

}
