#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <cstddef>
#include <cstring>
#include <type_traits>
#include <utility>

#if defined(__aarch64__)
#include <arm_neon.h>
#endif

/// Byte vectors on clang vector extensions, for kernels compiled for several targets (see `Common/TargetSpecific.h`).
/// The helpers take and return vectors by reference: by value, a vector wider than 128 bits changes the ABI without
/// AVX-512 (`-Wpsabi`). They are meant to be inlined into the target-specific function.
namespace DB::ByteVectors
{

/// The vector width of the `Default` target. Other targets, such as x86-64 below v3, s390x, PowerPC and RISC-V, have no
/// wider vectors or none at all, and wider ones take the stack frames past the limit.
#if defined(__AVX2__) || defined(__aarch64__)
constexpr size_t default_vector_bytes = 32;
#else
constexpr size_t default_vector_bytes = 16;
#endif

template <size_t N>
using U8 = UInt8 __attribute__((ext_vector_type(N)));

template <size_t N>
using I8 = Int8 __attribute__((ext_vector_type(N)));

template <size_t N>
using U32 = UInt32 __attribute__((ext_vector_type(N / 4)));

template <size_t N>
using U64 = UInt64 __attribute__((ext_vector_type(N / 8)));

template <size_t N>
using Mask = bool __attribute__((ext_vector_type(N)));

template <size_t N>
ALWAYS_INLINE void load(U8<N> & v, const void * p)
{
    memcpy(&v, p, N);
}

template <size_t N>
ALWAYS_INLINE void store(void * p, const U8<N> & v)
{
    memcpy(p, &v, N);
}

/// The first `count` lanes of 64.
ALWAYS_INLINE inline Mask<64> lowLanes64(size_t count)
{
    return __builtin_bit_cast(Mask<64>, count >= 64 ? ~0ULL : (1ULL << count) - 1);
}

namespace Impl
{

template <size_t N, size_t... I>
constexpr U8<N> laneIndices(std::index_sequence<I...>)
{
    return U8<N>{UInt8(I)...};
}

template <size_t N, size_t... I>
ALWAYS_INLINE void repeat16(const U8<16> & v, U8<N> & out, std::index_sequence<I...>)
{
    out = __builtin_shufflevector(v, v, (I % 16)...);
}

template <size_t N, size_t offset, size_t... I>
ALWAYS_INLINE void half(const U8<N> & v, U8<N / 2> & out, std::index_sequence<I...>)
{
    out = __builtin_shufflevector(v, v, (offset + I)...);
}

template <size_t N, size_t... I>
ALWAYS_INLINE void concat(const U8<N> & low, const U8<N> & high, U8<N * 2> & out, std::index_sequence<I...>)
{
    out = __builtin_shufflevector(low, high, I...);
}

}

/// `out[i] = table[index[i] & 15]`: `pshufb` with AVX2, `vpshufb` or `vpermb` with AVX-512, and `tbl` on AArch64,
/// where a vector wider than 16 bytes is looked up in 16-byte parts.
template <size_t N>
ALWAYS_INLINE void lookup16(const U8<16> & table, const U8<N> & index, U8<N> & out)
{
#if defined(__aarch64__)
    /// LLVM emits the variable shuffle as one extraction per lane and turns it into `tbl` if the indices are the lanes
    /// of one vector. It does not if the index is itself a shuffle of two vectors, which it splits into their lanes.
    if constexpr (N == 16)
    {
        out = __builtin_shufflevector(table, index & 15);
    }
    else
    {
        U8<N / 2> low_index;
        U8<N / 2> high_index;
        Impl::half<N, 0>(index, low_index, std::make_index_sequence<N / 2>{});
        Impl::half<N, N / 2>(index, high_index, std::make_index_sequence<N / 2>{});
        U8<N / 2> low;
        U8<N / 2> high;
        lookup16<N / 2>(table, low_index, low);
        lookup16<N / 2>(table, high_index, high);
        Impl::concat<N / 2>(low, high, out, std::make_index_sequence<N>{});
    }
#else
    U8<N> repeated;
    Impl::repeat16<N>(table, repeated, std::make_index_sequence<N>{});
    out = __builtin_shufflevector(repeated, index & 15);
#endif
}

/// `0xFF` in the first `count` lanes, of which there are at most 255, and 0 in the others.
template <size_t N>
ALWAYS_INLINE void lanesBelow(size_t count, U8<N> & out)
{
    static constexpr U8<N> indices = Impl::laneIndices<N>(std::make_index_sequence<N>{});
    out = __builtin_bit_cast(U8<N>, indices < static_cast<unsigned char>(count));
}

/// `out[i] = a[i] - b[i]` saturated at 0.
template <size_t N>
ALWAYS_INLINE void subSaturated(const U8<N> & a, const U8<N> & b, U8<N> & out)
{
    out = __builtin_elementwise_sub_sat(a, b);
}

/// One bit per lane of a vector of up to 64 bytes.
template <size_t N>
using LaneBits = std::conditional_t<N == 64, UInt64, std::conditional_t<N == 32, UInt32, UInt16>>;

/// Whether the high bit of any lane is set. AArch64 has no instruction that gathers a bit per lane, but it has a
/// maximum across lanes; x86 has the opposite.
template <size_t N>
ALWAYS_INLINE bool anyHighBit(const U8<N> & v)
{
#if defined(__aarch64__)
    return __builtin_reduce_max(v) >= 0x80;
#else
    return __builtin_bit_cast(LaneBits<N>, __builtin_convertvector(__builtin_bit_cast(I8<N>, v) < 0, Mask<N>)) != 0;
#endif
}

template <size_t N>
ALWAYS_INLINE bool anyNonZero(const U8<N> & v)
{
#if defined(__aarch64__)
    return __builtin_reduce_max(v) != 0;
#else
    return __builtin_bit_cast(LaneBits<N>, __builtin_convertvector(v != 0, Mask<N>)) != 0;
#endif
}

#if defined(__aarch64__)
/// The minimum of the lanes, with `uminv`: LLVM lowers `__builtin_reduce_min` of lanes that are 0 or 0xFF to a gather
/// of a bit per lane, which takes many more instructions.
template <size_t N>
ALWAYS_INLINE UInt8 minLane(const U8<N> & v)
{
    static_assert(N >= 16);
    if constexpr (N == 16)
    {
        return vminvq_u8(__builtin_bit_cast(uint8x16_t, v));
    }
    else
    {
        U8<N / 2> low;
        U8<N / 2> high;
        memcpy(&low, &v, N / 2);
        memcpy(&high, reinterpret_cast<const char *>(&v) + N / 2, N / 2);
        return minLane<N / 2>(__builtin_elementwise_min(low, high));
    }
}
#endif

template <size_t N>
ALWAYS_INLINE bool anyZero(const U8<N> & v)
{
#if defined(__aarch64__)
    return minLane<N>(v) == 0;
#else
    return __builtin_bit_cast(LaneBits<N>, __builtin_convertvector(v == 0, Mask<N>)) != 0;
#endif
}

}
