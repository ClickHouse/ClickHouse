#pragma once

/// Portable, clean-room PForDelta integer codec, generic over T (UInt32/UInt64).

#include <Compression/PFor/bulk.h>

#include <algorithm>
#include <optional>
#include <span>
#include <vector>

namespace DB::PFor
{

using detail::BLOCK;

/// Worst-case compressed byte count for `count` values of type T.
template <typename T>
inline constexpr size_t maxCompressedBytes(size_t count) noexcept
{
    return sizeof(T) * count + 2 * (count / BLOCK + 1) + 16;
}

/// Headerless block stream (the caller supplies count and mode); returns bytes written.
template <typename T>
inline size_t encodeBlocks(std::span<const T> in, Delta mode, uint8_t * out) noexcept
{
    return detail::bulkEncode<T>(in.data(), in.size(), mode, out);
}

/// Inverse of encodeBlocks; returns bytes consumed. Pass `end` to decode fail-closed (reads bounded, returns 0 on corrupt input); nullptr keeps the unchecked fast path.
/// With a delta mode, `prev` is the value before the stream: the first residual is a delta from it. The values must keep
/// `order` from `prev`, or the decode returns 0, with or without `end`: `prev < out[0] < out[1] < ...` in
/// `Order::strict`, or `prev <= out[0] < out[1] < ...` in `Order::strict_first_block` in mode `d0`.
template <typename T>
inline ALWAYS_INLINE size_t decodeBlocks(const uint8_t * in, size_t count, Delta mode, T * out, const uint8_t * end = nullptr, T prev = 0, Order order = Order::monotonic) noexcept
{
    /// The mode and the order are template parameters of the decode, so that a caller with constant ones compiles only its
    /// own one: always inlined, as the switch is too large for the compiler to inline it on its own, which would cost a
    /// call and the dispatch per block. The order matters only in mode `d0`: `none` has no order, and `d1` is strictly
    /// increasing anyway.
    switch (mode)
    {
        case Delta::none:
            return detail::bulkDecode<T, Delta::none, Order::monotonic>(in, count, out, end, prev);
        case Delta::d0:
            switch (order)
            {
                case Order::monotonic:
                    return detail::bulkDecode<T, Delta::d0, Order::monotonic>(in, count, out, end, prev);
                case Order::strict:
                    return detail::bulkDecode<T, Delta::d0, Order::strict>(in, count, out, end, prev);
                case Order::strict_first_block:
                    return detail::bulkDecode<T, Delta::d0, Order::strict_first_block>(in, count, out, end, prev);
            }
            return 0;
        case Delta::d1:
            return detail::bulkDecode<T, Delta::d1, Order::monotonic>(in, count, out, end, prev);
    }
    return 0;
}

/// Skips without decoding bytes `decodeBlocks` would consume for `count` values. Has the same `end` contract.
template <typename T>
inline size_t skipBlocks(const uint8_t * in, size_t count, const uint8_t * end = nullptr) noexcept
{
    return detail::bulkSkip<T>(in, count, end);
}

/// Header of a block of zeros.
inline constexpr uint8_t ZERO_BLOCK = 0x80;

/// The output of `encodeBlocks` for `count` zeros; returns bytes written.
inline size_t encodeZeros(size_t count, uint8_t * out) noexcept
{
    const size_t num_blocks = (count + BLOCK - 1) / BLOCK;
    std::fill_n(out, num_blocks, ZERO_BLOCK);
    return num_blocks;
}

/// Size of the `encodeZeros` output at `in`, or 0 if [in, end) does not start with it.
inline size_t matchZeros(const uint8_t * in, size_t count, const uint8_t * end) noexcept
{
    const size_t num_blocks = (count + BLOCK - 1) / BLOCK;
    if (static_cast<size_t>(end - in) < num_blocks || !std::all_of(in, in + num_blocks, [](uint8_t b) { return b == ZERO_BLOCK; }))
        return 0;
    return num_blocks;
}

/// Computes an upper bound on the bytes that `encodeBlocks` writes for a stream of values in `mode`, while
/// the stream grows one value at a time. A caller uses it to fill a buffer of a given size without encoding
/// the values. The bound holds because the encoder writes each block in its cheapest layout, and no layout
/// takes more than a header of two bytes plus the values, after the delta transform, packed at the width of
/// the widest one. The mode is a template parameter, as in `deltaApply`, because a caller checks the bound
/// for every value that it considers.
template <typename T, Delta mode>
class EncodedBytesBound
{
public:
    /// Appends `value` unless that makes the bound exceed `max_bytes`, and returns whether it did.
    bool tryAddValue(T value, size_t max_bytes) noexcept
    {
        const unsigned width = std::max(block_width, detail::bitWidth(detail::deltaResidual<mode>(value, prev)));
        if (full_blocks_bytes + 2 + detail::packedBytes(block_values + 1, width) > max_bytes)
            return false;

        prev = value;
        block_width = width;
        if (++block_values == BLOCK)
        {
            full_blocks_bytes += 2 + detail::packedBytes(BLOCK, block_width);
            block_values = 0;
            block_width = 0;
        }
        return true;
    }

private:
    /// The delta transform of the next value needs the last value of the stream.
    T prev = 0;

    /// The full blocks take at most this many bytes.
    size_t full_blocks_bytes = 0;

    /// The block being filled holds `block_values` values, and the widest of them takes `block_width` bits.
    unsigned block_values = 0;
    unsigned block_width = 0;
};

/// Self-describing compress into a caller buffer (>= maxCompressedBytes<T>): [varint count][u8 flags][block stream].
template <typename T>
inline size_t compressInto(std::span<const T> in, Delta mode, uint8_t * out) noexcept
{
    uint8_t * p = out;
    p += detail::putVarint(p, in.size());
    *p++ = static_cast<uint8_t>(static_cast<unsigned>(mode) | (sizeof(T) == 8 ? 4u : 0u));
    p += encodeBlocks<T>(in, mode, p);
    return static_cast<size_t>(p - out);
}

/// A decoded self-describing header: value count, delta mode, and the [body, end) block stream.
struct Header
{
    uint64_t count = 0;
    Delta mode = Delta::none;
    const uint8_t * body = nullptr;
    const uint8_t * end = nullptr;
};

/// Parse the self-describing header fail-closed; `expected_element_size` 0 accepts either stored width.
inline std::optional<Header> parseHeader(std::span<const uint8_t> in, size_t expected_element_size) noexcept
{
    Header h;
    h.end = in.data() + in.size();
    const uint8_t * p = detail::getVarintChecked(in.data(), h.end, h.count);
    if (!p || p >= h.end)
        return std::nullopt;
    const uint8_t flags = *p++;
    if (flags & ~0x7u)                            // only mode (bits 0-1) and width (bit 2) are defined
        return std::nullopt;
    if ((flags & 3u) == 3u)                       // mode must be none/d0/d1
        return std::nullopt;
    const size_t element_size = (flags & 4u) ? sizeof(uint64_t) : sizeof(uint32_t);
    if (expected_element_size && (element_size != expected_element_size))
        return std::nullopt;
    h.mode = static_cast<Delta>(flags & 3u);
    h.body = p;
    /// A block holds at most BLOCK values per byte, so a larger count cannot fit the body.
    if (h.count > static_cast<uint64_t>(h.end - h.body) * BLOCK)
        return std::nullopt;
    return h;
}

/// Parse the header of a buffer of T values; fails unless the stored element width matches T.
template <typename T>
inline std::optional<Header> parseHeader(std::span<const uint8_t> in) noexcept
{
    return parseHeader(in, sizeof(T));
}

/// Decompress a self-describing buffer into `out`; returns the value count, or 0 on malformed/truncated input.
template <typename T>
inline size_t decompressInto(std::span<const uint8_t> in, T * out) noexcept
{
    const std::optional<Header> h = parseHeader<T>(in);
    if (!h || h->count == 0)
        return 0;
    if (decodeBlocks<T>(h->body, static_cast<size_t>(h->count), h->mode, out, h->end) == 0)
        return 0;
    return static_cast<size_t>(h->count);
}

/// Number of values in a self-describing buffer of either width, safe to preallocate against; 0 if malformed.
inline size_t decompressedCount(std::span<const uint8_t> in) noexcept
{
    const std::optional<Header> h = parseHeader(in, 0);
    return h ? static_cast<size_t>(h->count) : 0;
}

/// Allocating convenience wrappers around compressInto/decompressInto.
template <typename T>
inline std::vector<uint8_t> compress(std::span<const T> in, Delta mode) // STYLE_CHECK_ALLOW_STD_CONTAINERS
{
    std::vector<uint8_t> out(maxCompressedBytes<T>(in.size())); // STYLE_CHECK_ALLOW_STD_CONTAINERS
    out.resize(compressInto<T>(in, mode, out.data()));
    return out;
}

/// Fail-closed: returns {} on any malformed input (bad header or truncated body).
template <typename T>
inline std::vector<T> decompress(std::span<const uint8_t> in) // STYLE_CHECK_ALLOW_STD_CONTAINERS
{
    const std::optional<Header> h = parseHeader<T>(in);
    if (!h)
        return {};
    std::vector<T> out(static_cast<size_t>(h->count)); // STYLE_CHECK_ALLOW_STD_CONTAINERS
    if (h->count && decodeBlocks<T>(h->body, static_cast<size_t>(h->count), h->mode, out.data(), h->end) == 0)
        return {};
    return out;
}

}
