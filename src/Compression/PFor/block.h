#pragma once

// One block of up to BLOCK residuals: frame-of-reference bit-packing with patched exceptions (PForDelta).
// Layout:
//   byte0 high bit set  -> constant block: low 7 bits = k value bytes, then k LE bytes (k == 0 => constant 0).
//   byte0 high bit clear -> normal block:
//        byte0 = base_width      base bit width (0..typeBits<T>)
//        byte1 = num_exceptions  values needing more than base_width bits
//        byte2 = patch_width     (only if num_exceptions > 0) high-bit width of the patches
//        base                    cnt values, low base_width bits each, bit-packed
//        positions               num_exceptions bytes, the exception indices: strictly increasing, each < cnt
//        patches                 num_exceptions values, patch_width bits each; patch = value >> base_width
// Decode unpacks the base then ORs each exception's high bits back in; base_width minimises total bytes.
// A full 128-value uint32 block with base_width in [1,31] uses the SIMD vertical layout, else the scalar packer (same packedBytes, so the stream is identical).

#include <Compression/PFor/bitpack.h>
#include <Compression/PFor/common.h>
#include <Compression/PFor/vertical.h>

#include <algorithm>
#include <bit>
#include <cstring>

namespace DB::PFor::detail
{

template <typename T>
inline ALWAYS_INLINE void packBase(const T * r, unsigned cnt, unsigned b, uint8_t * p) noexcept
{
#if PFOR_HAS_VERTICAL
    if constexpr (sizeof(T) == 4)
        if (cnt == BLOCK && b >= 1 && b <= 31)
        {
            packVertical32(reinterpret_cast<const uint32_t *>(r), b, p);
            return;
        }
#endif
    packBits<T>(r, cnt, b, p);
}

template <typename T>
inline ALWAYS_INLINE void unpackBase(const uint8_t * p, unsigned cnt, unsigned b, T * out) noexcept
{
#if PFOR_HAS_VERTICAL
    if constexpr (sizeof(T) == 4)
        if (cnt == BLOCK && b >= 1 && b <= 31)
        {
            unpackVertical32(p, b, reinterpret_cast<uint32_t *>(out));
            return;
        }
#endif
    unpackBits<T>(p, cnt, b, out);
}

/// The base width of a normal block, its number of exceptions, and the width of its widest value.
struct BaseWidthChoice
{
    unsigned max_width;
    unsigned base_width;
    unsigned num_exceptions;
};

/// Picks the base width that minimises the block. `count_wider_than(width)` is the number of values needing more than
/// `width` bits, the exceptions of base width `width`; it is called with decreasing widths. The exception count of the
/// winning width is recorded here rather than recounted over the block.
template <typename CountWiderThan>
inline ALWAYS_INLINE BaseWidthChoice chooseBaseWidth(unsigned cnt, unsigned max_width, CountWiderThan && count_wider_than) noexcept
{
    size_t best_cost = 2 + packedBytes(cnt, max_width);
    unsigned best_width = max_width;
    unsigned best_num_exceptions = 0;
    for (int width = static_cast<int>(max_width) - 1; width >= 0; --width)
    {
        const unsigned num_exceptions_at_width = count_wider_than(static_cast<unsigned>(width));
        const unsigned patch_width = max_width - static_cast<unsigned>(width);
        const size_t cost = 3 + packedBytes(cnt, static_cast<unsigned>(width))
            + num_exceptions_at_width + packedBytes(num_exceptions_at_width, patch_width);
        if (cost < best_cost)
        {
            best_cost = cost;
            best_width = static_cast<unsigned>(width);
            best_num_exceptions = num_exceptions_at_width;
        }
    }
    return {max_width, best_width, best_num_exceptions};
}

/// Chooses the base width with a bit-width histogram; `value_width(i)` is the bit width of value `i`.
template <typename T, typename ValueWidth>
inline ALWAYS_INLINE BaseWidthChoice chooseBaseWidthWithHistogram(unsigned cnt, ValueWidth && value_width) noexcept
{
    unsigned histogram[typeBits<T> + 1] = {0};
    unsigned max_width = 0;
    for (unsigned i = 0; i < cnt; ++i)
    {
        const unsigned width = value_width(i);
        ++histogram[width];
        max_width = std::max(width, max_width);
    }

    // The count of values needing more than `width` bits is a suffix sum over the histogram.
    unsigned num_exceptions = 0;
    return chooseBaseWidth(cnt, max_width, [&](unsigned width)
    {
        num_exceptions += histogram[width + 1];
        return num_exceptions;
    });
}

/// PowerPC uses the histogram: the SIMD exception count is not tested there.
#if PFOR_HAS_VERTICAL && !defined(__ALTIVEC__)
#    define PFOR_HAS_SIMD_EXCEPTION_COUNT 1
#else
#    define PFOR_HAS_SIMD_EXCEPTION_COUNT 0
#endif

#if PFOR_HAS_SIMD_EXCEPTION_COUNT
/// Chooses the base width by counting the exceptions of every candidate width with SIMD over the values' bit widths,
/// zero-padded to `padded_cnt`: a zero width is never an exception.
inline ALWAYS_INLINE BaseWidthChoice chooseBaseWidthWithSimd(const uint8_t * widths, unsigned cnt, unsigned padded_cnt, unsigned max_width) noexcept
{
    return chooseBaseWidth(cnt, max_width, [&](unsigned width)
    {
        const UInt8x16 width_vector = UInt8x16{} + static_cast<uint8_t>(width);
        // A mask has -1 in every true lane, so subtracting it counts. A lane counts at most BLOCK / 16.
        // `char` lanes, as a comparison gives, keep the extension of the lane sum below as it was on every target.
        VectorType<char, 16> counts{};
        for (unsigned i = 0; i < padded_cnt; i += 16)
        {
            UInt8x16 chunk;
            SIMD::load(chunk, widths + i);
            VectorType<char, 16> exceptions;
            SIMD::maskToLanes(SIMD::less(width_vector, chunk), exceptions);
            counts -= exceptions;
        }
        unsigned total = 0;
        for (unsigned lane = 0; lane < 16; ++lane)
            total += static_cast<unsigned>(counts[lane]);
        return total;
    });
}
#endif

/// The SIMD count costs a step per 16-value chunk and a reduction for every candidate width, while the increments of
/// a histogram serialise on the counter most values share. So 32-bit blocks of at least one chunk use the SIMD count
/// while they have at most 16 candidate widths per chunk, and other blocks and 64-bit values use the histogram.
template <typename T>
inline ALWAYS_INLINE BaseWidthChoice chooseBlockBaseWidth(const T * residuals, unsigned cnt) noexcept
{
#if PFOR_HAS_SIMD_EXCEPTION_COUNT
    if constexpr (sizeof(T) == 4)
    {
        if (cnt >= 16)
        {
            alignas(16) uint8_t widths[BLOCK];
            T all_bits = 0;
            for (unsigned i = 0; i < cnt; ++i)
            {
                widths[i] = static_cast<uint8_t>(std::bit_width(residuals[i]));
                all_bits |= residuals[i];
            }
            const unsigned padded_cnt = (cnt + 15) / 16 * 16;
            std::fill(widths + cnt, widths + padded_cnt, uint8_t{0});
            const auto max_width = static_cast<unsigned>(std::bit_width(all_bits));
            if (max_width <= padded_cnt)
                return chooseBaseWidthWithSimd(widths, cnt, padded_cnt, max_width);
            return chooseBaseWidthWithHistogram<T>(cnt, [&](unsigned i) -> unsigned { return widths[i]; });
        }
    }
#endif
    return chooseBaseWidthWithHistogram<T>(cnt, [&](unsigned i) { return bitWidth(residuals[i]); });
}

/// Encodes a block whose values are not all equal. Not inlined into `blockEncode`, so that its larger stack frame does
/// not slow down constant blocks.
template <typename T>
NO_INLINE size_t normalBlockEncode(const T * residuals, unsigned cnt, uint8_t * out) noexcept
{
    const BaseWidthChoice choice = chooseBlockBaseWidth(residuals, cnt);
    const unsigned max_width = choice.max_width;
    const unsigned base_width = choice.base_width;
    const unsigned num_exceptions = choice.num_exceptions;

    out[0] = static_cast<uint8_t>(base_width);
    out[1] = static_cast<uint8_t>(num_exceptions);
    uint8_t * p = out + 2;
    unsigned patch_width = 0;
    if (num_exceptions)
    {
        patch_width = max_width - base_width;
        *p++ = static_cast<uint8_t>(patch_width);
    }

    packBase<T>(residuals, cnt, base_width, p);
    p += packedBytes(cnt, base_width);

    if (num_exceptions)
    {
        uint8_t * exception_positions = p;
        p += num_exceptions;
        T patches[BLOCK];
        unsigned num_patches = 0;
        // base_width < max_width here, so the shift is defined (a full-width block has no exceptions).
        for (unsigned i = 0; i < cnt; ++i)
        {
            const T high_bits = static_cast<T>(residuals[i] >> base_width);
            if (high_bits)
            {
                exception_positions[num_patches] = static_cast<uint8_t>(i);
                patches[num_patches] = high_bits;
                ++num_patches;
            }
        }
        packBits<T>(patches, num_exceptions, patch_width, p);
        p += packedBytes(num_exceptions, patch_width);
    }
    return static_cast<size_t>(p - out);
}

template <typename T>
inline size_t blockEncode(const T * residuals, unsigned cnt, uint8_t * out) noexcept
{
    const bool all_equal = std::ranges::all_of(residuals + 1, residuals + cnt, [first = residuals[0]](T value) { return value == first; });
    if (all_equal)
    {
        const T constant = residuals[0];
        const unsigned num_bytes = (bitWidth(constant) + 7u) / 8u; // 0..sizeof(T)
        out[0] = static_cast<uint8_t>(0x80u | num_bytes);
        storeLE(out + 1, static_cast<uint64_t>(constant), num_bytes);
        return 1u + num_bytes;
    }
    return normalBlockEncode(residuals, cnt, out);
}

// Reconstruct values from residuals in `out` (prefix sum + carry). SIMD for uint32, scalar for uint64; `plus` is 0 for d0, 1 for d1.
// With `check_zero_delta`, returns whether a delta is zero, except the first one with `first_may_equal_prev`.
// The sums overflow on corrupted input, which the order check detects.
template <typename T, uint32_t plus, bool check_zero_delta = false>
inline ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW bool deltaApply(T * out, unsigned cnt, T & prev, bool first_may_equal_prev = false) noexcept
{
#if PFOR_HAS_VERTICAL
    if constexpr (sizeof(T) == 4)
    {
        uint32_t carry = static_cast<uint32_t>(prev);
        const bool has_zero_delta = deltaDecode32<plus, check_zero_delta>(reinterpret_cast<uint32_t *>(out), cnt, carry, first_may_equal_prev);
        prev = static_cast<T>(carry);
        return has_zero_delta;
    }
#endif
    bool has_zero_delta = false;
    T acc = prev;
    for (unsigned i = 0; i < cnt; ++i)
    {
        const T delta = static_cast<T>(out[i] + plus);
        if constexpr (check_zero_delta)
            has_zero_delta |= (delta == 0) & ((i != 0) | !first_may_equal_prev);
        acc = static_cast<T>(acc + delta);
        out[i] = acc;
    }
    prev = acc;
    return has_zero_delta;
}

/// Whether the values of a restored block keep their order from `prev`, from which they were restored: strictly increasing
/// with `strict` (from `prev` inclusive with `first_may_equal_prev`), non-decreasing otherwise. Compares the values one by
/// one, so it also sees an overflow of the prefix sum.
template <typename T>
inline bool isOrderedFrom(const T * out, unsigned cnt, T prev, bool strict, bool first_may_equal_prev) noexcept
{
    if (!strict)
    {
        bool non_decreasing = out[0] >= prev;
        for (unsigned i = 1; i < cnt; ++i)
            non_decreasing &= out[i] >= out[i - 1];
        return non_decreasing;
    }

    bool increasing = first_may_equal_prev ? out[0] >= prev : out[0] > prev;
    for (unsigned i = 1; i < cnt; ++i)
        increasing &= out[i] > out[i - 1];
    return increasing;
}

/// The largest sum of `cnt` deltas restored from residuals of `width` bits each (`width <= typeBits<T>`) plus `plus`.
template <typename T>
inline ALWAYS_INLINE Wide<T> maxDeltaSum(unsigned cnt, unsigned width, uint32_t plus) noexcept
{
    return ((Wide<T>(1) << width) - 1 + plus) * cnt;
}

/// Checks the order of a block of values restored from `prev` up to `last`, given whether a delta is zero and a bound on
/// the sum of the deltas, which comes from the widths in the block header. Below 2^typeBits<T>, the prefix sum overflows T
/// at most once, and then `last` is below `prev`. A delta of `d1` is not zero then either: it is zero only if its residual
/// is the largest T, which exceeds the bound. Only a block with a larger bound, which needs deltas of at least 2^25 for full
/// uint32 blocks, is compared value by value.
template <typename T>
inline ALWAYS_INLINE bool checkRestoredOrder(
    const T * out, unsigned cnt, T prev, T last, bool strict, bool first_may_equal_prev, bool has_zero_delta, Wide<T> max_delta_sum) noexcept
{
    if (max_delta_sum <= static_cast<Wide<T>>(static_cast<T>(~T(0))))
        return !has_zero_delta && last >= prev;
    return isOrderedFrom(out, cnt, prev, strict, first_may_equal_prev);
}

// Decodes one block. With non-null `end` it is fail-closed: reads are bounded and every header field validated; returns 0 on any violation (a valid block is >= 1 byte) so the caller can report corruption. nullptr keeps the fast path (field validation still runs).
// In a delta mode, also returns 0 unless the values keep `order` from `prev` (see `Order`), with or without `end`.
// `first_may_equal_prev` lets the first value equal `prev` in `Order::strict` in mode `d0`, as `Order::strict_first_block`.
template <typename T, Delta mode, Order order>
inline size_t blockDecode(const uint8_t * in, unsigned cnt, T * out, T & prev, const uint8_t * end, bool first_may_equal_prev) noexcept
{
    static_assert(order != Order::strict_first_block, "The first block is the flag `first_may_equal_prev` of `Order::strict`");
    constexpr uint32_t plus = mode == Delta::d1 ? 1 : 0;
    /// Only a delta of `d0` can be zero without exceeding the bound of `checkRestoredOrder`. In `d1`, a zero delta comes
    /// from a residual that overflows, which breaks the order also for the first value.
    constexpr bool check_zero_delta = order == Order::strict && mode == Delta::d0;
    constexpr bool strict = order == Order::strict || mode == Delta::d1;
    first_may_equal_prev = check_zero_delta && first_may_equal_prev;
    const T prev_before_block = prev;

    const auto need = [end](const uint8_t * from, size_t bytes) noexcept
    {
        return !end || (from <= end && static_cast<size_t>(end - from) >= bytes);
    };

    if (!need(in, 1))
        return 0;
    const uint8_t b0 = in[0];
    if (b0 & 0x80u)
    {
        const unsigned k = b0 & 0x7Fu;
        if (k > sizeof(T) || !need(in + 1, k)) // loadLE reads k bytes
            return 0;
        const T c = static_cast<T>(loadLE(in + 1, k));
        for (unsigned i = 0; i < cnt; ++i)
            out[i] = c;
        if constexpr (mode != Delta::none)
        {
            /// Every delta is `c + plus`, so their sum is known exactly.
            const Wide<T> delta = static_cast<Wide<T>>(c) + plus;
            const bool has_zero_delta = check_zero_delta && delta == 0 && (cnt > 1 || !first_may_equal_prev);
            if (has_zero_delta || delta * cnt > static_cast<T>(~prev))
                return 0;
            deltaApply<T, plus>(out, cnt, prev);
        }
        return 1u + k;
    }

    const unsigned b = b0;
    if (b > typeBits<T> || !need(in, 2))
        return 0;
    const unsigned e = in[1];
    if (e > cnt || (e && b >= typeBits<T>)) // e values must fit patches[BLOCK]; exceptions need b < typeBits (shift-safe)
        return 0;
    const uint8_t * p = in + 2;
    unsigned hb = 0;
    if (e)
    {
        if (!need(p, 1))
            return 0;
        hb = *p++;
        // Valid exceptions have hb in [1, typeBits<T> - b]; hb == 0 drops the patch, larger shifts bits out of T (b < typeBits<T> here, so no underflow).
        if (hb == 0 || hb > typeBits<T> - b)
            return 0;
    }

    const size_t base_bytes = packedBytes(cnt, b);
    if (!need(p, base_bytes))
        return 0;

    // Fused single pass: a full uint32 delta block with no exceptions unpacks and prefix-sums in one sweep.
#if PFOR_HAS_VERTICAL
    if constexpr (sizeof(T) == 4 && mode != Delta::none)
        if (e == 0 && cnt == BLOCK && b >= 1 && b <= 31)
        {
            uint32_t carry = static_cast<uint32_t>(prev);
            const bool has_zero_delta
                = unpackVertical32FusedDelta<plus, check_zero_delta>(p, b, reinterpret_cast<uint32_t *>(out), carry, first_may_equal_prev);
            if (!checkRestoredOrder<T>(out, cnt, prev_before_block, carry, strict, first_may_equal_prev, has_zero_delta, maxDeltaSum<T>(BLOCK, b, plus)))
                return 0;
            prev = static_cast<T>(carry);
            return static_cast<size_t>((p + base_bytes) - in);
        }
#endif

    unpackBase<T>(p, cnt, b, out);
    p += base_bytes;

    /// The base parts of the residuals take `b` bits, and the exceptions add their patches.
    [[maybe_unused]] Wide<T> max_delta_sum = maxDeltaSum<T>(cnt, b, plus);

    if (e)
    {
        if (!need(p, e))
            return 0;
        const uint8_t * pos = p;
        p += e;
        const size_t patch_bytes = packedBytes(e, hb);
        if (!need(p, patch_bytes))
            return 0;
        T patches[BLOCK];
        unpackBits<T>(p, e, hb, patches);
        p += patch_bytes;
        for (unsigned j = 0; j < e; ++j)
        {
            // blockEncode emits strictly increasing positions; a duplicate would OR two patches into one value.
            if ((pos[j] >= cnt) || ((j > 0) && (pos[j] <= pos[j - 1])))
                return 0;
            out[pos[j]] |= patches[j] << b;
            if constexpr (mode != Delta::none)
                max_delta_sum += static_cast<Wide<T>>(patches[j]) << b;
        }
    }

    if constexpr (mode != Delta::none)
    {
        const bool has_zero_delta = deltaApply<T, plus, check_zero_delta>(out, cnt, prev, first_may_equal_prev);
        if (!checkRestoredOrder<T>(out, cnt, prev_before_block, prev, strict, first_may_equal_prev, has_zero_delta, max_delta_sum))
            return 0;
    }
    return static_cast<size_t>(p - in);
}

// Returns the byte size of the block of `cnt` values at `in`, read from its header without decoding. Returns 0 where
// `blockDecode` would, except that exception positions are not checked: they do not affect the size.
template <typename T>
inline size_t blockSkip(const uint8_t * in, unsigned cnt, const uint8_t * end = nullptr) noexcept
{
    const auto need = [end](const uint8_t * from, size_t bytes) noexcept
    {
        return !end || (from <= end && static_cast<size_t>(end - from) >= bytes);
    };

    if (!need(in, 1))
        return 0;

    const uint8_t b0 = in[0];
    if (b0 & 0x80u)
    {
        const unsigned k = b0 & 0x7Fu;
        if (k > sizeof(T) || !need(in + 1, k))
            return 0;
        return 1u + k;
    }

    const unsigned b = b0;
    if (b > typeBits<T> || !need(in, 2))
        return 0;

    const unsigned e = in[1];
    if (e > cnt || (e && b >= typeBits<T>))
        return 0;

    size_t bytes = 2 + packedBytes(cnt, b);
    if (e)
    {
        if (!need(in + 2, 1))
            return 0;

        const unsigned hb = in[2];
        if (hb == 0 || hb > typeBits<T> - b)
            return 0;

        bytes += 1 + e + packedBytes(e, hb);
    }

    return !need(in, bytes) ? 0 : bytes;
}

}
