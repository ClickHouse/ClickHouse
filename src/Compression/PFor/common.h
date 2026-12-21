#pragma once

// Shared low-level helpers: bit-width/mask utilities, packed-size arithmetic, little-endian byte loads/stores.

#include <base/defines.h>

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace DB::PFor
{

/// Delta mode applied before block encoding, which `compress` stores in its header: none = as-is, d0 = gaps v[i]-v[i-1]
/// (non-decreasing), d1 = gaps-1 (strictly increasing).
enum class Delta : uint8_t { none = 0, d0 = 1, d1 = 2 };

/// How `decodeBlocks` restores the values from the residuals, and the order of the values that it checks besides
/// well-formed bytes: a corrupted stream out of order is rejected instead of being decoded. The prefix sum of the deltas
/// restores the values, and it breaks the order if it overflows T, or if a delta is zero in strictly increasing values.
/// A stream is written in a `Delta` mode, never in `d0_strict`, which reads a stream of `d0` whose values the caller
/// knows to strictly increase.
enum class DecodeMode : uint8_t
{
    /// The residuals as they are, in no order.
    none = 0,
    /// The gaps of `d0`: `prev <= v[0] <= v[1] <= ...`. The check of the order in `d0` and `d1` costs a bound on the sum of
    /// the deltas from the block header and a comparison of the last value per block.
    d0 = 1,
    /// The gaps minus one of `d1`: `prev < v[0] < v[1] < ...`.
    d1 = 2,
    /// The gaps of `d0`, of strictly increasing values: `prev <= v[0] < v[1] < ...`, which also costs a vector minimum of
    /// the deltas. The first value may equal `prev`, which suits a stream with a leading zero delta.
    d0_strict = 3,
};

/// The decode of a stream written in `mode`.
constexpr DecodeMode decodeModeOf(Delta mode) noexcept
{
    return static_cast<DecodeMode>(mode);
}

static_assert(decodeModeOf(Delta::none) == DecodeMode::none);
static_assert(decodeModeOf(Delta::d0) == DecodeMode::d0);
static_assert(decodeModeOf(Delta::d1) == DecodeMode::d1);

namespace detail
{

/// Values per block. The last block of a stream may hold fewer.
inline constexpr unsigned BLOCK = 128;

template <typename T>
inline constexpr unsigned typeBits = 8u * sizeof(T);

/// Accumulator wide enough to hold a T value shifted by up to 7 carry bits.
template <typename T>
using Wide = std::conditional_t<(sizeof(T) <= 4), uint64_t, unsigned __int128>;

/// Number of significant bits in v (0 when v == 0).
template <typename T>
inline ALWAYS_INLINE unsigned bitWidth(T v) noexcept
{
    if (v == 0)
        return 0;
    if constexpr (sizeof(T) <= 4)
        return 32u - static_cast<unsigned>(__builtin_clz(static_cast<uint32_t>(v)));
    else
        return 64u - static_cast<unsigned>(__builtin_clzll(static_cast<uint64_t>(v)));
}

/// Mask of the low b bits (b may be 0 or >= typeBits<T>).
template <typename T>
inline ALWAYS_INLINE T lowMask(unsigned b) noexcept
{
    if (b == 0)
        return T(0);
    if (b >= typeBits<T>)
        return static_cast<T>(~T(0));
    return static_cast<T>((T(1) << b) - 1);
}

/// Bytes needed to bit-pack n values at width b.
inline ALWAYS_INLINE constexpr size_t packedBytes(size_t n, unsigned b) noexcept
{
    return (n * static_cast<size_t>(b) + 7) / 8;
}

/// Store the low k (0..8) bytes of v, little-endian. Endianness-independent on the wire.
inline ALWAYS_INLINE void storeLE(uint8_t * p, uint64_t v, unsigned k) noexcept
{
    for (unsigned i = 0; i < k; ++i)
        p[i] = static_cast<uint8_t>(v >> (8u * i));
}

/// Load k (0..8) little-endian bytes into a u64.
inline ALWAYS_INLINE uint64_t loadLE(const uint8_t * p, unsigned k) noexcept
{
    uint64_t v = 0;
    for (unsigned i = 0; i < k; ++i)
        v |= static_cast<uint64_t>(p[i]) << (8u * i);
    return v;
}

}
}
