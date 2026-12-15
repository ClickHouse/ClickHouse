#pragma once

#include <base/simd.h>

/// The operations of `base/simd.h` that need an intrinsic, because no vector expression compiles to their instruction.
/// A separate header: `<arm_neon.h>` is about 1 MB of preprocessed text, too much for every user of `base/simd.h`.

#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#elif defined(__x86_64__) && defined(__SSSE3__)
#include <tmmintrin.h>
#elif defined(__x86_64__) && defined(__SSE2__)
#include <emmintrin.h>
#endif

namespace SIMD
{

/// `table[indices[i]]` in lane `i`, with every index below 16: `pshufb` or `tbl`. A shuffle with a variable mask in vector
/// code (`__builtin_shufflevector(table, indices)`) masks the indices with 15 first, which these do not need.
ALWAYS_INLINE inline UInt8x16 shuffleBytes(const UInt8x16 & table, const UInt8x16 & indices) noexcept
{
#if defined(__aarch64__) && defined(__ARM_NEON)
    return __builtin_bit_cast(UInt8x16, vqtbl1q_u8(__builtin_bit_cast(uint8x16_t, table), __builtin_bit_cast(uint8x16_t, indices)));
#elif defined(__x86_64__) && defined(__SSSE3__)
    return __builtin_bit_cast(UInt8x16, _mm_shuffle_epi8(__builtin_bit_cast(__m128i, table), __builtin_bit_cast(__m128i, indices)));
#else
    /// A variable shuffle in vector code would mask the indices with 15 first.
    UInt8x16 res{};
    for (size_t i = 0; i < 16; ++i)
        res[i] = table[indices[i]];
    return res;
#endif
}

#if defined(__aarch64__) && defined(__ARM_NEON)
/// The minimum of the lanes, with `uminv`: LLVM lowers `__builtin_reduce_min` of lanes that are 0 or 0xFF to a gather
/// of a bit per lane, which takes many more instructions.
template <size_t N>
ALWAYS_INLINE UInt8 minLane(const UInt8VectorType<N> & v) noexcept
{
    static_assert(N >= 16);
    if constexpr (N == 16)
    {
        return vminvq_u8(__builtin_bit_cast(uint8x16_t, v));
    }
    else
    {
        UInt8VectorType<N / 2> low;
        UInt8VectorType<N / 2> high;
        __builtin_memcpy(&low, &v, N / 2);
        __builtin_memcpy(&high, reinterpret_cast<const char *>(&v) + N / 2, N / 2);
        return minLane<N / 2>(__builtin_elementwise_min(low, high));
    }
}
#endif

/// Whether any lane is zero.
template <size_t N>
ALWAYS_INLINE bool anyZero(const UInt8VectorType<N> & v) noexcept
{
#if defined(__aarch64__) && defined(__ARM_NEON)
    return minLane<N>(v) == 0;
#else
    return bitMask<N>(isZero(v)) != 0;
#endif
}

/// A bit per lane of a vector of 0x00 and 0xFF lanes, lane 0 lowest: `pmovmskb` on x86. NEON has no such instruction:
/// each lane keeps its own bit of its half, and three rounds of `addp` sum the halves into the two bytes of the mask.
ALWAYS_INLINE inline UInt16 bitMask16(const UInt8x16 & lanes) noexcept
{
#if defined(__aarch64__) && defined(__ARM_NEON)
    const uint8x16_t bit_per_lane = {1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128};
    uint8x16_t sums = vandq_u8(__builtin_bit_cast(uint8x16_t, lanes), bit_per_lane);
    sums = vpaddq_u8(sums, sums);
    sums = vpaddq_u8(sums, sums);
    sums = vpaddq_u8(sums, sums);
    return vgetq_lane_u16(vreinterpretq_u16_u8(sums), 0);
#elif defined(__SSE2__) && defined(__x86_64__)
    return static_cast<UInt16>(_mm_movemask_epi8(__builtin_bit_cast(__m128i, lanes)));
#else
    return bitMask<16>(nonZero(lanes));
#endif
}

}
