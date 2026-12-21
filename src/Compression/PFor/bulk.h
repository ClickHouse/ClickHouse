#pragma once

// Block-stream framing + LEB128 varints + delta transform. Headerless: caller supplies count and mode; the last block may be partial.

#include <Compression/PFor/block.h>
#include <Compression/PFor/common.h>

namespace DB::PFor::detail
{

/// LEB128 unsigned varint.
inline ALWAYS_INLINE size_t putVarint(uint8_t * p, uint64_t v) noexcept
{
    size_t n = 0;
    while (v >= 0x80)
    {
        p[n++] = static_cast<uint8_t>(v | 0x80u);
        v >>= 7;
    }
    p[n++] = static_cast<uint8_t>(v);
    return n;
}

inline ALWAYS_INLINE size_t getVarint(const uint8_t * p, uint64_t & v) noexcept
{
    v = 0;
    unsigned shift = 0;
    size_t n = 0;
    uint8_t b = 0;
    do
    {
        b = p[n++];
        v |= static_cast<uint64_t>(b & 0x7Fu) << shift;
        shift += 7;
    } while (b & 0x80u);
    return n;
}

/// Bounded LEB128 read: returns the position past the varint, or nullptr on truncation or an
/// overlong (> 64-bit) encoding. Fail-closed analogue of CH readVarUInt(x, istr, size).
inline ALWAYS_INLINE const uint8_t * getVarintChecked(const uint8_t * p, const uint8_t * end, uint64_t & v) noexcept
{
    v = 0;
    unsigned shift = 0;
    while (true)
    {
        if (p >= end || shift >= 64)
            return nullptr;
        const uint8_t b = *p++;
        // 10th byte (shift == 63) holds only bit 63: payload must be 0 or 1 with no continuation, else the value exceeds 64 bits.
        if (shift == 63 && b > 1)
            return nullptr;
        v |= static_cast<uint64_t>(b & 0x7Fu) << shift;
        if (!(b & 0x80u))
            return p;
        shift += 7;
    }
}

/// Returns the residual that the blocks of a stream in `mode` encode for `value`, which follows `prev` in the
/// stream. `bulkEncode` and `EncodedBytesBound` share it, so that the bound always matches the encoding.
template <Delta mode, typename T>
inline ALWAYS_INLINE T deltaResidual(T value, T prev) noexcept
{
    if constexpr (mode == Delta::none)
        return value;
    else
        return static_cast<T>(value - prev - (mode == Delta::d1 ? 1 : 0));
}

template <typename T>
inline size_t bulkEncode(const T * in, size_t n, Delta mode, uint8_t * out) noexcept
{
    if (n == 0)
        return 0;
    uint8_t * p = out;
    T prev = 0;
    T residuals[BLOCK];
    for (size_t s = 0; s < n; s += BLOCK)
    {
        const unsigned cnt = static_cast<unsigned>((n - s < BLOCK) ? (n - s) : BLOCK);
        // blockEncode reads at most `cnt` values through a const pointer, so no delta means no copy.
        const T * block = in + s;
        switch (mode)
        {
            case Delta::none:
                break;
            case Delta::d0:
                for (unsigned i = 0; i < cnt; ++i)
                {
                    residuals[i] = deltaResidual<Delta::d0>(in[s + i], prev);
                    prev = in[s + i];
                }
                block = residuals;
                break;
            case Delta::d1:
                for (unsigned i = 0; i < cnt; ++i)
                {
                    residuals[i] = deltaResidual<Delta::d1>(in[s + i], prev);
                    prev = in[s + i];
                }
                block = residuals;
                break;
        }
        p += blockEncode<T>(block, cnt, p);
    }
    return static_cast<size_t>(p - out);
}

// With non-null `end`, a corrupt block makes blockDecode return 0, propagated as a 0 return here so the caller can report CORRUPTED_DATA.
// So does a block out of `order`, with or without `end`.
template <typename T, Delta mode, Order order>
inline size_t bulkDecode(const uint8_t * in, size_t count, T * out, const uint8_t * end, T prev) noexcept
{
    if (count == 0)
        return 0;

    /// `Order::strict_first_block` decodes the blocks as `Order::strict` does, with a flag that lets the first value of the
    /// stream equal `prev`, so that both orders share one decode of a block.
    constexpr bool first_may_equal_prev = order == Order::strict_first_block;
    constexpr Order block_order = first_may_equal_prev ? Order::strict : order;
    const uint8_t * p = in;
    for (size_t s = 0; s < count; s += BLOCK)
    {
        const unsigned cnt = static_cast<unsigned>((count - s < BLOCK) ? (count - s) : BLOCK);
        // blockDecode reconstructs delta in-place, threading the running carry through `prev`.
        const size_t bytes = blockDecode<T, mode, block_order>(p, cnt, out + s, prev, end, first_may_equal_prev && s == 0);
        if (bytes == 0)
            return 0;
        p += bytes;
    }
    return static_cast<size_t>(p - in);
}

// Size of the blocks holding `count` values, from their headers alone. Returns 0 on a corrupt block, as bulkDecode does.
template <typename T>
inline size_t bulkSkip(const uint8_t * in, size_t count, const uint8_t * end = nullptr) noexcept
{
    if (count == 0)
        return 0;

    const uint8_t * p = in;
    for (size_t s = 0; s < count; s += BLOCK)
    {
        const unsigned cnt = static_cast<unsigned>((count - s < BLOCK) ? (count - s) : BLOCK);
        const size_t bytes = blockSkip<T>(p, cnt, end);

        if (bytes == 0)
            return 0;

        p += bytes;
    }

    return static_cast<size_t>(p - in);
}

}
