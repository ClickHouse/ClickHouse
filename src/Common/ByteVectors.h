#pragma once

#include <base/defines.h>
#include <base/simd.h>
#include <base/simd_intrinsics.h>
#include <base/types.h>

#include <cstddef>
#include <cstring>
#include <type_traits>
#include <utility>

/// Helpers for byte kernels compiled for several targets (see `Common/TargetSpecific.h`), on the vector types and helpers
/// of `base/simd.h`, whose rules apply here too.
namespace DB::ByteVectors
{

/// The vector width of the `Default` target. Other targets, such as x86-64 below v3, s390x, PowerPC and RISC-V, have no
/// wider vectors or none at all, and wider ones take the stack frames past the limit.
#if defined(__AVX2__) || CH_SIMD_ARM
constexpr size_t default_vector_bytes = 32;
#else
constexpr size_t default_vector_bytes = 16;
#endif

/// The first `count` lanes of 64.
ALWAYS_INLINE inline BoolVectorType<64> lowLanes64(size_t count) noexcept
{
    return __builtin_bit_cast(BoolVectorType<64>, count >= 64 ? ~0ULL : (1ULL << count) - 1);
}

namespace Impl
{

template <size_t N, size_t... I>
constexpr UInt8VectorType<N> laneIndices(std::index_sequence<I...>)
{
    return UInt8VectorType<N>{UInt8(I)...};
}

template <size_t N, size_t... I>
ALWAYS_INLINE void repeat16(const UInt8VectorType<16> & v, UInt8VectorType<N> & out, std::index_sequence<I...>) noexcept
{
    out = __builtin_shufflevector(v, v, (I % 16)...);
}

template <size_t N, size_t offset, size_t... I>
ALWAYS_INLINE void half(const UInt8VectorType<N> & v, UInt8VectorType<N / 2> & out, std::index_sequence<I...>) noexcept
{
    out = __builtin_shufflevector(v, v, (offset + I)...);
}

template <size_t N, size_t... I>
ALWAYS_INLINE void concat(const UInt8VectorType<N> & low, const UInt8VectorType<N> & high, UInt8VectorType<N * 2> & out, std::index_sequence<I...>) noexcept
{
    out = __builtin_shufflevector(low, high, I...);
}

}

/// `out[i] = table[index[i] & 15]`: `pshufb` with AVX2, `vpshufb` or `vpermb` with AVX-512, and `tbl` on AArch64,
/// where a vector wider than 16 bytes is looked up in 16-byte parts.
template <size_t N>
ALWAYS_INLINE void lookup16(const UInt8VectorType<16> & table, const UInt8VectorType<N> & index, UInt8VectorType<N> & out) noexcept
{
#if CH_SIMD_ARM
    /// LLVM emits the variable shuffle as one extraction per lane and turns it into `tbl` if the indices are the lanes
    /// of one vector. It does not if the index is itself a shuffle of two vectors, which it splits into their lanes.
    if constexpr (N == 16)
    {
        out = __builtin_shufflevector(table, index & 15);
    }
    else
    {
        UInt8VectorType<N / 2> low_index;
        UInt8VectorType<N / 2> high_index;
        Impl::half<N, 0>(index, low_index, std::make_index_sequence<N / 2>{});
        Impl::half<N, N / 2>(index, high_index, std::make_index_sequence<N / 2>{});
        UInt8VectorType<N / 2> low;
        UInt8VectorType<N / 2> high;
        lookup16<N / 2>(table, low_index, low);
        lookup16<N / 2>(table, high_index, high);
        Impl::concat<N / 2>(low, high, out, std::make_index_sequence<N>{});
    }
#else
    UInt8VectorType<N> repeated;
    Impl::repeat16<N>(table, repeated, std::make_index_sequence<N>{});
    out = __builtin_shufflevector(repeated, index & 15);
#endif
}

/// `0xFF` in the first `count` lanes, of which there are at most 255, and 0 in the others.
template <size_t N>
ALWAYS_INLINE void lanesBelow(size_t count, UInt8VectorType<N> & out) noexcept
{
    static constexpr UInt8VectorType<N> indices = Impl::laneIndices<N>(std::make_index_sequence<N>{});
    SIMD::maskToLanes(SIMD::less(indices, UInt8VectorType<N>{} + static_cast<unsigned char>(count)), out);
}

/// `out[i] = a[i] - b[i]` saturated at 0.
template <size_t N>
ALWAYS_INLINE void subSaturated(const UInt8VectorType<N> & a, const UInt8VectorType<N> & b, UInt8VectorType<N> & out) noexcept
{
    out = __builtin_elementwise_sub_sat(a, b);
}

}
