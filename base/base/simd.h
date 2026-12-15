#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <bit>
#include <cstddef>
#include <type_traits>
#include <utility>

/// Vector types and helpers on clang vector extensions, for code that compiles to SIMD instructions on every target
/// without intrinsics: x86 (see `Common/TargetSpecific.h` for the dispatch), AArch64, PowerPC, s390x, RISC-V.
///
/// Rules for code that uses them:
/// - Vectors are `ext_vector_type`, which counts lanes: `UInt8VectorType<16>` is `UInt8x16`.
/// - A scalar becomes a vector with `V{} + x`, or as the operand of an operator (`v & 15`).
/// - Compare with the functions of `SIMD`, not with `==`, `<` and the others: with `-maltivec` on PowerPC the result
///   of a comparison operator is the deprecated `vector bool`, and the build fails.
/// - Helpers take vectors by reference: by value, a vector wider than 128 bits changes the ABI without AVX-512
///   (`-Wpsabi`). They are meant to be inlined into the target-specific function.
/// - A bit mask of lanes (`SIMD::bitMask`) has lane 0 in its lowest bit on every target.

template <typename T, size_t N>
using VectorType = T __attribute__((ext_vector_type(N)));

template <size_t N> using UInt8VectorType = VectorType<UInt8, N>;
template <size_t N> using Int8VectorType = VectorType<Int8, N>;
template <size_t N> using UInt16VectorType = VectorType<UInt16, N>;
template <size_t N> using Int16VectorType = VectorType<Int16, N>;
template <size_t N> using UInt32VectorType = VectorType<UInt32, N>;
template <size_t N> using Int32VectorType = VectorType<Int32, N>;
template <size_t N> using UInt64VectorType = VectorType<UInt64, N>;
template <size_t N> using Int64VectorType = VectorType<Int64, N>;
template <size_t N> using Float32VectorType = VectorType<Float32, N>;
template <size_t N> using Float64VectorType = VectorType<Float64, N>;
/// One `bool` per lane: what `SIMD::equal` and the other comparisons return, and the mask of masked loads and stores.
template <size_t N> using BoolVectorType = VectorType<bool, N>;

using UInt8x8 = UInt8VectorType<8>;
using UInt8x16 = UInt8VectorType<16>;
using UInt8x32 = UInt8VectorType<32>;
using UInt8x64 = UInt8VectorType<64>;
using Int8x16 = Int8VectorType<16>;
using Int8x32 = Int8VectorType<32>;
using Int8x64 = Int8VectorType<64>;
using UInt16x8 = UInt16VectorType<8>;
using UInt16x16 = UInt16VectorType<16>;
using UInt16x32 = UInt16VectorType<32>;
using UInt16x64 = UInt16VectorType<64>;
using UInt32x2 = UInt32VectorType<2>;
using UInt32x4 = UInt32VectorType<4>;
using UInt32x8 = UInt32VectorType<8>;
using UInt32x16 = UInt32VectorType<16>;
using UInt64x1 = UInt64VectorType<1>;
using UInt64x2 = UInt64VectorType<2>;
using UInt64x4 = UInt64VectorType<4>;
using UInt64x8 = UInt64VectorType<8>;
using Int64x2 = Int64VectorType<2>;
using Int64x4 = Int64VectorType<4>;

namespace SIMD
{

/// Lanes of a vector type, and their type.
template <typename V>
constexpr size_t lanes = __builtin_vectorelements(V);

template <typename V>
using Element = std::remove_cvref_t<decltype(std::declval<V>()[0])>;

/// The unsigned integer with a bit per lane of a vector of `N` lanes, `N` up to 64.
template <size_t N>
using BitMaskType = std::conditional_t<(N > 32), UInt64, std::conditional_t<(N > 16), UInt32, std::conditional_t<(N > 8), UInt16, UInt8>>>;

/// Unaligned load and store of a whole vector.
template <typename V>
ALWAYS_INLINE void load(V & v, const void * p)
{
    __builtin_memcpy(&v, p, sizeof(V));
}

template <typename V>
ALWAYS_INLINE void store(void * p, const V & v)
{
    __builtin_memcpy(p, &v, sizeof(V));
}

/// Lanes that are not zero. Not a comparison: `__builtin_convertvector` to `bool` lanes is `!= 0`.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> nonZero(const V & v)
{
    return __builtin_convertvector(v, BoolVectorType<lanes<V>>);
}

/// Lanes that are zero. `!v` is not a comparison operator either, and it compiles better than `~` of `nonZero`.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> isZero(const V & v)
{
    return __builtin_convertvector(!v, BoolVectorType<lanes<V>>);
}

template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> notEqual(const V & a, const V & b)
{
    return nonZero(V(a ^ b));
}

template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> equal(const V & a, const V & b)
{
    return isZero(V(a ^ b));
}

/// `a < b` for unsigned lanes.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> less(const V & a, const V & b)
{
    static_assert(std::is_unsigned_v<Element<V>>);
    return nonZero(V(__builtin_elementwise_sub_sat(b, a)));
}

/// `a >= b` for unsigned lanes.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> greaterOrEqual(const V & a, const V & b)
{
    static_assert(std::is_unsigned_v<Element<V>>);
    return isZero(V(__builtin_elementwise_sub_sat(b, a)));
}

/// Lanes with the highest bit set: the negative ones of signed lanes.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> highBit(const V & v)
{
    return nonZero(V(v >> (sizeof(v[0]) * 8 - 1)));
}

/// All ones in the lanes of `mask` and zeros elsewhere, as lanes of `V`.
template <typename V>
ALWAYS_INLINE void maskToLanes(const BoolVectorType<lanes<V>> & mask, V & out)
{
    out = -__builtin_convertvector(mask, V);
}

/// A bit per lane, lane 0 lowest. A bit cast of `bool` lanes follows the byte order, so big-endian targets reverse it.
template <size_t N>
ALWAYS_INLINE BitMaskType<N> bitMask(const BoolVectorType<N> & mask)
{
    static_assert(N <= 8 || N == 16 || N == 32 || N == 64);
    using Bits = std::conditional_t<(N < 8), UInt8, BitMaskType<N>>;
    auto bits = __builtin_bit_cast(Bits, mask);
    if constexpr (std::endian::native == std::endian::big)
    {
        if constexpr (sizeof(Bits) == 8)
            bits = __builtin_bitreverse64(bits);
        else if constexpr (sizeof(Bits) == 4)
            bits = __builtin_bitreverse32(bits);
        else if constexpr (sizeof(Bits) == 2)
            bits = __builtin_bitreverse16(bits);
        else
            bits = __builtin_bitreverse8(bits);
    }
    if constexpr (N < 8)
        bits &= (1U << N) - 1;
    return bits;
}

template <size_t N>
ALWAYS_INLINE bool any(const BoolVectorType<N> & mask)
{
    return __builtin_reduce_or(mask);
}

template <size_t N>
ALWAYS_INLINE bool all(const BoolVectorType<N> & mask)
{
    return __builtin_reduce_and(mask);
}

/// Whether the high bit of any lane is set. AArch64 has no instruction that gathers a bit per lane, but it has a
/// maximum across lanes; x86 has the opposite.
template <typename V>
ALWAYS_INLINE bool anyHighBit(const V & v)
{
#if defined(__aarch64__)
    static_assert(std::is_unsigned_v<Element<V>>);
    return __builtin_reduce_max(v) >= (Element<V>(1) << (sizeof(Element<V>) * 8 - 1));
#else
    return bitMask<lanes<V>>(highBit(v)) != 0;
#endif
}

template <typename V>
ALWAYS_INLINE bool anyNonZero(const V & v)
{
#if defined(__aarch64__)
    return __builtin_reduce_max(v) != 0;
#else
    return bitMask<lanes<V>>(nonZero(v)) != 0;
#endif
}

}

#if defined(__aarch64__) && defined(__ARM_NEON)

#pragma clang diagnostic ignored "-Wreserved-identifier"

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
    UInt16x8 halves = __builtin_bit_cast(UInt16x8, res) >> 4;
    return __builtin_bit_cast(uint64_t, __builtin_convertvector(halves, UInt8x8));
}

#endif
