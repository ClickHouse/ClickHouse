#pragma once

#if defined(__aarch64__) && defined(__ARM_NEON)

#include <cstdint>

#      pragma clang diagnostic ignored "-Wreserved-identifier"

/// A few NEON operations written with clang vector extensions instead of the intrinsics of <arm_neon.h>: they compile
/// to the same instructions, and <arm_neon.h> is ~1 MB of preprocessed text, which every build would preprocess (and a
/// compiler cache hash) for each of the thousands of translation units that include this header.
using SimdUInt8x16 = uint8_t __attribute__((vector_size(16)));

/// Unaligned 16-byte load (`ldr q`).
inline SimdUInt8x16 simdLoad16(const void * p)
{
    SimdUInt8x16 res;
    __builtin_memcpy(&res, p, sizeof(res));
    return res;
}

/// All-ones bytes where `a` and `b` are equal, zero bytes elsewhere (`cmeq`).
inline SimdUInt8x16 simdEqual(SimdUInt8x16 a, SimdUInt8x16 b)
{
    return __builtin_bit_cast(SimdUInt8x16, a == b);
}

/// All-ones bytes where `a` is zero (`cmeq #0`).
inline SimdUInt8x16 simdEqualZero(SimdUInt8x16 a)
{
    return __builtin_bit_cast(SimdUInt8x16, a == 0);
}

/// Sums of adjacent pairs of bytes: of `a` in the low half of the result, of `b` in the high half (`addp`).
inline SimdUInt8x16 simdPairwiseAdd(SimdUInt8x16 a, SimdUInt8x16 b)
{
    return __builtin_shufflevector(a, b, 0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30)
        + __builtin_shufflevector(a, b, 1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29, 31);
}

/// The low 8 bytes as an integer (`fmov`).
inline uint64_t simdLow64(SimdUInt8x16 a)
{
    return __builtin_bit_cast(uint64_t, __builtin_shufflevector(a, a, 0, 1, 2, 3, 4, 5, 6, 7));
}

/// Returns a 64 bit mask of nibbles (4 bits for each byte) of a 16-byte vector of all-0/all-1 bytes (`shrn #4`).
/// Accepts `SimdUInt8x16` as well as the `uint8x16_t` of <arm_neon.h>.
template <typename Vector>
requires(sizeof(Vector) == 16)
inline uint64_t getNibbleMask(Vector res)
{
    using UInt16x8 = uint16_t __attribute__((vector_size(16)));
    using UInt8x8 = uint8_t __attribute__((vector_size(8)));
    UInt16x8 halves = __builtin_bit_cast(UInt16x8, res) >> 4;
    return __builtin_bit_cast(uint64_t, __builtin_convertvector(halves, UInt8x8));
}

#endif
