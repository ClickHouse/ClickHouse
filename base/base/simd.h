#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <type_traits>
#include <utility>

/// The SIMD code paths of this build: NEON on AArch64, SSE2 and up on x86-64 (check `__SSSE3__`, `__AVX2__` and the
/// others for more). `defined(__SSE2__)` is not the same: PowerPC builds define it and emulate the SSE2 intrinsics.
/// Always 0 or 1: test them with `#if`, so that `-Wundef` catches a file that does not include this one.
/// NOLINTBEGIN(modernize-macro-to-enum): for `#if`, where an enum does not work.
#if defined(__aarch64__) && defined(__ARM_NEON)
#define CH_SIMD_ARM 1
#else
#define CH_SIMD_ARM 0
#endif

#if defined(__x86_64__) && defined(__SSE2__)
#define CH_SIMD_X86 1
#else
#define CH_SIMD_X86 0
#endif
/// NOLINTEND(modernize-macro-to-enum)

/// Vector types and helpers on clang vector extensions, for code that compiles to SIMD instructions on every target
/// without intrinsics: x86 (see `Common/TargetSpecific.h` for the dispatch), AArch64, PowerPC, s390x, RISC-V.
///
/// Rules for code that uses them:
/// - Vectors are `ext_vector_type`, which counts lanes: `UInt8VectorType<16>` is `UInt8x16`.
/// - A scalar becomes a vector with `V{} + x`, or as the operand of an operator (`v & 15`).
/// - Compare with the functions of `SIMD`, not with `==`, `<` and the others: with `-maltivec` on PowerPC the result
///   of a comparison operator is the deprecated `vector bool`, and the build fails. Mind their two forms (see there).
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

/// Unaligned load and store of a whole vector. The pointer keeps its type, which tells the compiler its alignment.
template <typename V, typename T>
ALWAYS_INLINE void load(V & v, const T * p) noexcept
{
    __builtin_memcpy(&v, p, sizeof(V));
}

template <typename V, typename T>
ALWAYS_INLINE void store(T * p, const V & v) noexcept
{
    __builtin_memcpy(p, &v, sizeof(V));
}

/// Comparisons. Each has two forms:
/// - `f(a, b)` gives `bool` lanes, for `bitMask`, `any`, `all` and masked loads and stores. Only for 8 lanes or more:
///   fewer `bool` lanes are packed into a byte, which x86 code still packs and unpacks after inlining.
/// - `f(a, b, out)` gives all ones in the lanes where it holds and zeros elsewhere, as lanes of `V`, for any lane count.
/// None of them uses a comparison operator: `__builtin_convertvector` to `bool` lanes is `!= 0`, and `!v` is `== 0`.

template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> nonZero(const V & v) noexcept
{
    static_assert(lanes<V> >= 8, "use nonZero(v, out)");
    return __builtin_convertvector(v, BoolVectorType<lanes<V>>);
}

template <typename V>
ALWAYS_INLINE void nonZero(const V & v, V & out) noexcept
{
    out = -__builtin_convertvector(__builtin_convertvector(v, BoolVectorType<lanes<V>>), V);
}

/// `!v` compiles better than `~` of `nonZero`.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> isZero(const V & v) noexcept
{
    static_assert(lanes<V> >= 8, "use isZero(v, out)");
    return __builtin_convertvector(!v, BoolVectorType<lanes<V>>);
}

template <typename V>
ALWAYS_INLINE void isZero(const V & v, V & out) noexcept
{
    out = -__builtin_convertvector(__builtin_convertvector(!v, BoolVectorType<lanes<V>>), V);
}

template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> notEqual(const V & a, const V & b) noexcept
{
    return nonZero(V(a ^ b));
}

template <typename V>
ALWAYS_INLINE void notEqual(const V & a, const V & b, V & out) noexcept
{
    nonZero(V(a ^ b), out);
}

template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> equal(const V & a, const V & b) noexcept
{
    return isZero(V(a ^ b));
}

template <typename V>
ALWAYS_INLINE void equal(const V & a, const V & b, V & out) noexcept
{
    isZero(V(a ^ b), out);
}

/// `a < b` for unsigned lanes.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> less(const V & a, const V & b) noexcept
{
    static_assert(std::is_unsigned_v<Element<V>>);
    return nonZero(V(__builtin_elementwise_sub_sat(b, a)));
}

template <typename V>
ALWAYS_INLINE void less(const V & a, const V & b, V & out) noexcept
{
    static_assert(std::is_unsigned_v<Element<V>>);
    nonZero(V(__builtin_elementwise_sub_sat(b, a)), out);
}

/// `a >= b` for unsigned lanes.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> greaterOrEqual(const V & a, const V & b) noexcept
{
    static_assert(std::is_unsigned_v<Element<V>>);
    return isZero(V(__builtin_elementwise_sub_sat(b, a)));
}

template <typename V>
ALWAYS_INLINE void greaterOrEqual(const V & a, const V & b, V & out) noexcept
{
    static_assert(std::is_unsigned_v<Element<V>>);
    isZero(V(__builtin_elementwise_sub_sat(b, a)), out);
}

/// `a > b` for signed and unsigned lanes: the maximum differs from `b` exactly there.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> greater(const V & a, const V & b) noexcept
{
    return notEqual(V(__builtin_elementwise_max(a, b)), b);
}

template <typename V>
ALWAYS_INLINE void greater(const V & a, const V & b, V & out) noexcept
{
    notEqual(V(__builtin_elementwise_max(a, b)), b, out);
}

/// Lanes with the highest bit set: the negative ones of signed lanes.
template <typename V>
ALWAYS_INLINE BoolVectorType<lanes<V>> highBit(const V & v) noexcept
{
    return nonZero(V(v >> (sizeof(Element<V>) * 8 - 1)));
}

template <typename V>
ALWAYS_INLINE void highBit(const V & v, V & out) noexcept
{
    nonZero(V(v >> (sizeof(Element<V>) * 8 - 1)), out);
}

/// All ones in the lanes of `mask` and zeros elsewhere, as lanes of `V`.
template <typename V>
ALWAYS_INLINE void maskToLanes(const BoolVectorType<lanes<V>> & mask, V & out) noexcept
{
    out = -__builtin_convertvector(mask, V);
}

/// A bit per lane, lane 0 lowest. A bit cast of `bool` lanes follows the byte order, so big-endian targets reverse it.
template <size_t N>
ALWAYS_INLINE BitMaskType<N> bitMask(const BoolVectorType<N> & mask) noexcept
{
    static_assert(N == 8 || N == 16 || N == 32 || N == 64);
    auto bits = __builtin_bit_cast(BitMaskType<N>, mask);
    if constexpr (std::endian::native == std::endian::big)
    {
        if constexpr (N == 64)
            bits = __builtin_bitreverse64(bits);
        else if constexpr (N == 32)
            bits = __builtin_bitreverse32(bits);
        else if constexpr (N == 16)
            bits = __builtin_bitreverse16(bits);
        else
            bits = __builtin_bitreverse8(bits);
    }
    return bits;
}

/// A bit per non-zero lane of `v`, lane 0 lowest, for any lane count up to 64: the `bool` lanes stay in one expression.
template <typename V>
ALWAYS_INLINE BitMaskType<lanes<V>> bitMaskOfNonZero(const V & v) noexcept
{
    constexpr size_t N = lanes<V>;
    if constexpr (N >= 8)
    {
        return bitMask<N>(__builtin_convertvector(v, BoolVectorType<N>));
    }
    else
    {
        static_assert(std::endian::native == std::endian::little, "fewer than 8 lanes are not handled on big-endian");
        return __builtin_bit_cast(UInt8, __builtin_convertvector(v, BoolVectorType<N>)) & ((1U << N) - 1);
    }
}

template <size_t N>
ALWAYS_INLINE bool any(const BoolVectorType<N> & mask) noexcept
{
    return __builtin_reduce_or(mask);
}

template <size_t N>
ALWAYS_INLINE bool all(const BoolVectorType<N> & mask) noexcept
{
    return __builtin_reduce_and(mask);
}

/// Whether the high bit of any lane is set. AArch64 has no instruction that gathers a bit per lane, but it has a
/// maximum across lanes; x86 has the opposite.
template <typename V>
ALWAYS_INLINE bool anyHighBit(const V & v) noexcept
{
#if CH_SIMD_ARM
    static_assert(std::is_unsigned_v<Element<V>>);
    return __builtin_reduce_max(v) >= (Element<V>(1) << (sizeof(Element<V>) * 8 - 1));
#else
    return bitMask<lanes<V>>(highBit(v)) != 0;
#endif
}

template <typename V>
ALWAYS_INLINE bool anyNonZero(const V & v) noexcept
{
#if CH_SIMD_ARM
    /// Unsigned: the signed maximum of a zero lane and a negative lane is zero.
    using Unsigned = VectorType<std::make_unsigned_t<Element<V>>, lanes<V>>;
    return __builtin_reduce_max(__builtin_bit_cast(Unsigned, v)) != 0;
#else
    return bitMask<lanes<V>>(nonZero(v)) != 0;
#endif
}

/// The number of set lanes of `lanes_of(block)`, a `BoolVectorType<64>`, over the whole blocks of 64 bytes from `pos` to
/// `end`; advances `pos` past them. One byte counter per lane, so the loop touches no scalar code per block: `vpcmpeqb`
/// plus `vpsubb` on x86, `cmtst` plus `sub` on NEON. The counters are summed every 255 blocks; 64 * 255 fits in `UInt16`.
template <typename LanesOf>
ALWAYS_INLINE __attribute__((min_vector_width(512))) size_t countLanesInBlocks(const UInt8 *& pos, const UInt8 * end, LanesOf && lanes_of)
{
    constexpr size_t max_blocks_before_widening = 255;
    size_t count = 0;
    while (static_cast<size_t>(end - pos) >= 64)
    {
        const size_t blocks = std::min(max_blocks_before_widening, static_cast<size_t>(end - pos) / 64);
        UInt8x64 counters = {};
        for (size_t i = 0; i < blocks; ++i, pos += 64)
            counters += __builtin_convertvector(lanes_of(pos), UInt8x64);
        count += __builtin_reduce_add(__builtin_convertvector(counters, UInt16x64));
    }
    return count;
}

template <size_t shift, typename V, size_t... I>
ALWAYS_INLINE V shiftLanesUp(const V & v, std::index_sequence<I...>) noexcept
{
    static_assert(shift < lanes<V>);
    /// The low lanes read the top lanes of the zero vector: the backends match consecutive indices.
    return __builtin_shufflevector(V{}, v, (lanes<V> + I - shift)...);
}

/// Lanes moved up by `shift`, with zeros in the low lanes: a step of a prefix sum (`pslldq` on x86, `ext` on AArch64).
template <size_t shift, typename V>
ALWAYS_INLINE V shiftLanesUp(const V & v) noexcept
{
    return shiftLanesUp<shift>(v, std::make_index_sequence<lanes<V>>{});
}

template <size_t lane, typename V, size_t... I>
ALWAYS_INLINE V broadcastLane(const V & v, std::index_sequence<I...>) noexcept
{
    static_assert(lane < lanes<V>);
    return __builtin_shufflevector(v, v, (I * 0 + lane)...);
}

/// Lane `lane` of `v` in every lane.
template <size_t lane, typename V>
ALWAYS_INLINE V broadcastLane(const V & v) noexcept
{
    return broadcastLane<lane>(v, std::make_index_sequence<lanes<V>>{});
}

}

#if CH_SIMD_ARM

#pragma clang diagnostic ignored "-Wreserved-identifier"

/// A few NEON operations written with clang vector extensions instead of the intrinsics of <arm_neon.h>: they compile
/// to the same instructions, and <arm_neon.h> is ~1 MB of preprocessed text, which every build would preprocess (and a
/// compiler cache hash) for each of the thousands of translation units that include this header.

/// Unaligned 16-byte load (`ldr q`).
inline UInt8x16 simdLoad16(const void * p)
{
    UInt8x16 res;
    SIMD::load(res, p);
    return res;
}

/// All-ones bytes where `a` and `b` are equal, zero bytes elsewhere (`cmeq`).
inline UInt8x16 simdEqual(const UInt8x16 & a, const UInt8x16 & b)
{
    UInt8x16 res;
    SIMD::equal(a, b, res);
    return res;
}

/// All-ones bytes where `a` is zero (`cmeq #0`).
inline UInt8x16 simdEqualZero(const UInt8x16 & a)
{
    UInt8x16 res;
    SIMD::isZero(a, res);
    return res;
}

/// Sums of adjacent pairs of bytes: of `a` in the low half of the result, of `b` in the high half (`addp`).
inline UInt8x16 simdPairwiseAdd(const UInt8x16 & a, const UInt8x16 & b)
{
    return __builtin_shufflevector(a, b, 0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30)
        + __builtin_shufflevector(a, b, 1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29, 31);
}

/// The low 8 bytes as an integer (`fmov`).
inline UInt64 simdLow64(const UInt8x16 & a)
{
    return __builtin_bit_cast(UInt64, __builtin_shufflevector(a, a, 0, 1, 2, 3, 4, 5, 6, 7));
}

/// Returns a 64 bit mask of nibbles (4 bits for each byte) of a 16-byte vector of all-0/all-1 bytes (`shrn #4`).
/// Accepts any 16-byte vector: `UInt8x16` as well as the `uint8x16_t` of <arm_neon.h>.
template <typename Vector>
requires(sizeof(Vector) == 16)
inline UInt64 getNibbleMask(const Vector & res)
{
    UInt16x8 halves = __builtin_bit_cast(UInt16x8, res) >> 4;
    return __builtin_bit_cast(UInt64, __builtin_convertvector(halves, UInt8x8));
}

#endif
