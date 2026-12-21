#pragma once

// SIMD vertical bit-packing for full 128-value uint32_t blocks. Independently authored.
//
// Values are laid out in 4 interleaved 32-bit lanes: value i -> lane (i & 3), row (i >> 2),
// 32 rows per lane. The 4 lanes share one bit cursor, so a 16-byte stripe carries one
// 32-bit chunk of every lane and decode emits 4 values per vector step. The byte layout is
// exactly packedBytes(128, b) = 16*b bytes -- identical in size to the scalar horizontal
// packing, just reordered for parallel extraction. Used only for b in [1, 31]; b == 0 / 32
// and partial blocks / uint64 stay on the scalar path.
//
// Vector extensions lower each lane op to one SSE/NEON instruction.

#include <Compression/PFor/common.h>
#include <base/simd.h>

#include <bit>
#include <cstring>
#include <utility>

#if defined(__clang__)
#    define PFOR_HAS_VERTICAL 1
#else
#    define PFOR_HAS_VERTICAL 0
#endif

#if PFOR_HAS_VERTICAL

namespace DB::PFor::detail
{

/// Loads and stores stay `memcpy`: through a `uint32_t *` it keeps the 4-byte alignment, which `SIMD::load` and
/// `SIMD::store` lose (RISC-V then accesses each byte).

// The packed stream is canonical little-endian (matching bitpack.h), but a vector store/load is
// native-endian, so byte-swap each 32-bit lane on big-endian targets. On little-endian this is the
// identity and folds back to a plain 16-byte move, leaving the fast path unchanged.
inline ALWAYS_INLINE UInt32x4 bswapLanes(const UInt32x4 & v) noexcept
{
    return UInt32x4{__builtin_bswap32(v[0]), __builtin_bswap32(v[1]), __builtin_bswap32(v[2]), __builtin_bswap32(v[3])};
}

inline ALWAYS_INLINE void storeStripeLE(uint8_t * p, UInt32x4 v) noexcept
{
    if constexpr (std::endian::native == std::endian::big)
        v = bswapLanes(v);
    std::memcpy(p, &v, 16);
}

inline ALWAYS_INLINE UInt32x4 loadStripeLE(const uint8_t * p) noexcept
{
    UInt32x4 v;
    std::memcpy(&v, p, 16);
    if constexpr (std::endian::native == std::endian::big)
        v = bswapLanes(v);
    return v;
}

inline ALWAYS_INLINE void packVertical32(const uint32_t * r, unsigned b, uint8_t * out) noexcept
{
    const uint32_t m = (1u << b) - 1u; // b in [1,31]
    const UInt32x4 mask = UInt32x4{} + m;
    UInt32x4 acc{};
    unsigned bits = 0;
    uint8_t * p = out;
    for (unsigned row = 0; row < 32; ++row)
    {
        UInt32x4 v;
        std::memcpy(&v, r + 4u * row, 16);
        v &= mask;
        acc |= v << bits;
        const unsigned nb = bits + b;
        if (nb >= 32)
        {
            storeStripeLE(p, acc);
            p += 16;
            if (nb == 32)
            {
                acc = UInt32x4{};
                bits = 0;
            }
            else
            {
                acc = v >> (32 - bits); // bits > 0 here, so shift in [1,31]
                bits = nb - 32;
            }
        }
        else
        {
            bits = nb;
        }
    }
}

inline ALWAYS_INLINE void unpackVertical32(const uint8_t * in, unsigned b, uint32_t * out) noexcept
{
    const uint32_t m = (1u << b) - 1u; // b in [1,31]
    const UInt32x4 mask = UInt32x4{} + m;
    UInt32x4 acc{};
    unsigned bits = 0;
    const uint8_t * p = in;
    for (unsigned row = 0; row < 32; ++row)
    {
        UInt32x4 outv;
        if (bits >= b)
        {
            outv = acc & mask;
            acc >>= b;
            bits -= b;
        }
        else
        {
            UInt32x4 w = loadStripeLE(p);
            p += 16;
            outv = (acc | (w << bits)) & mask; // low `bits` from acc, the rest from w
            acc = w >> (b - bits); // b - bits in [1,31]
            bits = 32 - (b - bits);
        }
        std::memcpy(out + 4u * row, &outv, 16);
    }
}

/// The smallest of the deltas of two groups `x` and `y`, folded into `min_delta` for the check of `check_zero_delta` that
/// no delta is zero. The first delta of a block may be zero if the first value may equal the value before the block:
/// `skip_first` is then 1 in its lane, and zero after the first step.
inline ALWAYS_INLINE void foldMinDelta(UInt32x4 & min_delta, UInt32x4 & skip_first, UInt32x4 x, UInt32x4 y) noexcept
{
    min_delta = __builtin_elementwise_min(min_delta, __builtin_elementwise_min(x | skip_first, y));
    skip_first = UInt32x4{};
}

inline ALWAYS_INLINE UInt32x4 initialSkipFirst(bool first_may_equal_prev) noexcept
{
    return UInt32x4{first_may_equal_prev ? 1u : 0u, 0, 0, 0};
}

// SIMD delta reconstruction (inclusive prefix sum) over a contiguous uint32 residual
// array, with a running carry across blocks. `plus` is 0 for d0 and 1 for d1 (gap-1).
// Replaces the scalar prefix-sum: each 4-lane group does a 2-step in-vector scan
// (lane-wise left shifts, which lower to a single byte-shift each) plus the carry.
// With `check_zero_delta`, returns whether a delta is zero, except the first one with `first_may_equal_prev`.
// The sums overflow on corrupted input, which the order check detects.
template <uint32_t plus, bool check_zero_delta = false>
inline ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW bool deltaDecode32(uint32_t * out, unsigned cnt, uint32_t & carry, bool first_may_equal_prev = false) noexcept
{
    const UInt32x4 plusv = UInt32x4{} + plus;
    UInt32x4 cv = UInt32x4{} + carry;
    [[maybe_unused]] UInt32x4 min_delta = ~UInt32x4{};
    [[maybe_unused]] UInt32x4 skip_first = initialSkipFirst(first_may_equal_prev);
    unsigned i = 0;
    /// Two groups per step: their local sums do not depend on the carry, so the carry chain is one add and one broadcast per 8 values.
    for (; i + 8 <= cnt; i += 8)
    {
        UInt32x4 x;
        UInt32x4 y;
        std::memcpy(&x, out + i, 16);
        std::memcpy(&y, out + i + 4, 16);
        x += plusv;
        y += plusv;
        if constexpr (check_zero_delta)
            foldMinDelta(min_delta, skip_first, x, y);
        x += SIMD::shiftLanesUp<1>(x);
        y += SIMD::shiftLanesUp<1>(y);
        x += SIMD::shiftLanesUp<2>(x);
        y += SIMD::shiftLanesUp<2>(y);
        y += SIMD::broadcastLane<3>(x);
        x += cv;
        y += cv;
        std::memcpy(out + i, &x, 16);
        std::memcpy(out + i + 4, &y, 16);
        cv = SIMD::broadcastLane<3>(y);
    }
    uint32_t c = cv[0];
    bool has_zero_delta = false;
    if constexpr (check_zero_delta)
    {
        /// A block of less than 8 values has no vector step, and its first delta is in the tail.
        has_zero_delta = cnt >= 8 && __builtin_reduce_min(min_delta) == 0;

        if (i == 0 && first_may_equal_prev)
        {
            c += out[0] + plus;
            out[0] = c;
            i = 1;
        }
    }
    for (; i < cnt; ++i) // tail of at most 7 values
    {
        const uint32_t delta = out[i] + plus;
        /// Not a minimum: the compiler may turn it into a branch on the data.
        if constexpr (check_zero_delta)
            has_zero_delta |= delta == 0;
        c += delta;
        out[i] = c;
    }
    carry = c;
    return has_zero_delta;
}

// Fused single-pass unpack + delta: like unpackVertical32 but each row's 4 residuals are
// prefix-summed with the running carry and stored as final values, so there is no second
// pass over the output. Valid only for exception-free blocks (residuals == decoded base).
// plus is 0 for d0, 1 for d1. With `check_zero_delta`, returns whether a delta is zero as `deltaDecode32` does.
template <uint32_t plus, bool check_zero_delta = false>
inline ALWAYS_INLINE bool unpackVertical32FusedDelta(
    const uint8_t * in, unsigned b, uint32_t * out, uint32_t & carry, bool first_may_equal_prev = false) noexcept
{
    const uint32_t m = (1u << b) - 1u; // b in [1,31]
    const UInt32x4 mask = UInt32x4{} + m;
    const UInt32x4 plusv = UInt32x4{} + plus;
    UInt32x4 acc{};
    unsigned bits = 0;
    const uint8_t * p = in;
    UInt32x4 cv = UInt32x4{} + carry;
    [[maybe_unused]] UInt32x4 min_delta = ~UInt32x4{};
    [[maybe_unused]] UInt32x4 skip_first = initialSkipFirst(first_may_equal_prev);
    auto unpack_row = [&]() ALWAYS_INLINE
    {
        UInt32x4 v;
        if (bits >= b)
        {
            v = acc & mask;
            acc >>= b;
            bits -= b;
        }
        else
        {
            UInt32x4 w = loadStripeLE(p);
            p += 16;
            v = (acc | (w << bits)) & mask;
            acc = w >> (b - bits);
            bits = 32 - (b - bits);
        }
        return v + plusv;
    };
    /// Two rows per step, as in `deltaDecode32`: the carry chain is one add and one broadcast per 8 values.
    for (unsigned row = 0; row < 32; row += 2)
    {
        UInt32x4 x = unpack_row();
        UInt32x4 y = unpack_row();
        if constexpr (check_zero_delta)
            foldMinDelta(min_delta, skip_first, x, y);
        x += SIMD::shiftLanesUp<1>(x);
        y += SIMD::shiftLanesUp<1>(y);
        x += SIMD::shiftLanesUp<2>(x);
        y += SIMD::shiftLanesUp<2>(y);
        y += SIMD::broadcastLane<3>(x);
        x += cv;
        y += cv;
        std::memcpy(out + 4u * row, &x, 16);
        std::memcpy(out + 4u * row + 4, &y, 16);
        cv = SIMD::broadcastLane<3>(y);
    }
    carry = cv[0];
    return check_zero_delta && __builtin_reduce_min(min_delta) == 0;
}

}

#endif // PFOR_HAS_VERTICAL
