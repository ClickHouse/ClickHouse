#pragma once

#include <bit>
#include <cstring>
#include <type_traits>
#include <utility>
#include <base/defines.h>
#include <base/simd.h>
#include <base/types.h>
#include <base/unaligned.h>

/** Both transposes exchange the two indices of an 8x8 tile: the byte transpose moves the byte at
  * 8 * j + b to 8 * b + j across eight consecutive lanes, and the bit transpose does the same one
  * level down, within a lane. The scalar loops below carry out either exchange one byte (or one
  * bit) at a time. The byte exchange instead becomes a single whole-vector byte shuffle, and the
  * bit exchange three mask-and-shift delta swaps per lane.
  *
  * The kernels are written with generic clang vectors, so no arch-specific code or runtime
  * dispatch is needed: the compiler lowers each permutation to the target's own shuffle sequence.
  * Bytes are addressed in native order, so the fast path also requires a little-endian build to
  * match the little-endian on-disk format; others fall back to the scalar loops.
  */
#if (CH_SIMD_X86 || CH_SIMD_ARM) \
    && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#define T64_CODEC_SIMD_TRANSPOSE 1
#else
#define T64_CODEC_SIMD_TRANSPOSE 0
#endif

namespace DB::T64Transpose
{

/// Shared helpers below have a single implementation used by both the scalar and SIMD kernels and called directly from the codec.
/// The two transpose kernels that genuinely diverge live in the `scalar` and `simd` namespaces, and `active` picks one at compile time.

template <typename T>
T restoreCommonBits(T value, T common_negative, T common_positive, T sign_bit)
{
    if constexpr (std::is_signed_v<T>)
    {
        if (sign_bit && !(value & sign_bit))
            return static_cast<T>(value | common_positive);
    }

    return static_cast<T>(value | common_negative);
}

template <typename T>
void transposeBytes(T value, UInt64 * matrix, UInt32 col)
{
    unsigned char * matrix8 = reinterpret_cast<unsigned char *>(matrix);
    const unsigned char * value8 = reinterpret_cast<const unsigned char *>(&value);

    if constexpr (sizeof(T) > 4)
    {
        matrix8[64 * 7 + col] = value8[7];
        matrix8[64 * 6 + col] = value8[6];
        matrix8[64 * 5 + col] = value8[5];
        matrix8[64 * 4 + col] = value8[4];
    }

    if constexpr (sizeof(T) > 2)
    {
        matrix8[64 * 3 + col] = value8[3];
        matrix8[64 * 2 + col] = value8[2];
    }

    if constexpr (sizeof(T) > 1)
        matrix8[64 * 1 + col] = value8[1];

    matrix8[64 * 0 + col] = value8[0];
}

template <typename T>
T reverseTransposeBytes(const UInt64 * matrix, UInt32 col)
{
    UInt64 value = 0;
    const auto * matrix8 = reinterpret_cast<const unsigned char *>(matrix);

    /// Byte k of the value is stored at matrix row k (each row is 64 bytes) and belongs at bit 8 * k.
    for (size_t k = 0; k < sizeof(T); ++k)
        value |= static_cast<UInt64>(matrix8[64 * k + col]) << (8 * k);

    return static_cast<T>(value);
}


namespace scalar
{

inline ALWAYS_INLINE void transpose64x8(UInt64 * src_dst)
{
    const auto * src8 = reinterpret_cast<const unsigned char *>(src_dst);
    UInt64 dst[8] = {};

    for (UInt32 i = 0; i < 64; ++i)
    {
        UInt64 value = src8[i];
        dst[0] |= (value & 0x1) << i;
        dst[1] |= ((value >> 1) & 0x1) << i;
        dst[2] |= ((value >> 2) & 0x1) << i;
        dst[3] |= ((value >> 3) & 0x1) << i;
        dst[4] |= ((value >> 4) & 0x1) << i;
        dst[5] |= ((value >> 5) & 0x1) << i;
        dst[6] |= ((value >> 6) & 0x1) << i;
        dst[7] |= ((value >> 7) & 0x1) << i;
    }

    memcpy(src_dst, dst, 8 * sizeof(UInt64));
}

inline ALWAYS_INLINE void reverseTranspose64x8(UInt64 * src_dst)
{
    UInt8 dst8[64];

    for (UInt32 i = 0; i < 64; ++i)
    {
        dst8[i] = static_cast<UInt8>(
            ((src_dst[0] >> i) & 0x1) | (((src_dst[1] >> i) & 0x1) << 1) | (((src_dst[2] >> i) & 0x1) << 2)
            | (((src_dst[3] >> i) & 0x1) << 3) | (((src_dst[4] >> i) & 0x1) << 4) | (((src_dst[5] >> i) & 0x1) << 5)
            | (((src_dst[6] >> i) & 0x1) << 6) | (((src_dst[7] >> i) & 0x1) << 7));
    }

    memcpy(src_dst, dst8, 8 * sizeof(UInt64));
}

/// `matrix8[64 * byte + col]` = byte-th byte of `src[col]`, filling the matrix column by column.
template <typename T>
ALWAYS_INLINE void transposeMatrixBytes(const T * src, UInt64 * matrix, UInt32 tail)
{
    for (UInt32 col = 0; col < tail; ++col)
        transposeBytes(src[col], matrix, col);
}

/// Inverse of `transposeMatrixBytes`, fused with `restoreCommonBits` and the stores.
template <typename T>
ALWAYS_INLINE void
reverseTransposeMatrixBytes(const UInt64 * matrix, char * dst, UInt32 tail, T common_negative, T common_positive, T sign_bit)
{
    for (UInt32 col = 0; col < tail; ++col)
    {
        T value = reverseTransposeBytes<T>(matrix, col);
        value = restoreCommonBits(value, common_negative, common_positive, sign_bit);
        unalignedStore<T>(dst + col * sizeof(T), value);
    }
}

}


#if T64_CODEC_SIMD_TRANSPOSE
namespace simd
{

/// Move the byte at position 8 * j + b to 8 * b + j, i.e. transpose the 8x8 tile of bytes formed by
/// eight consecutive 64-bit lanes. Self-inverse, so one helper serves both directions. The vector is
/// passed by pointer: a 64-byte vector argument is split across registers without AVX-512, which
/// changes the ABI.
template <size_t... i>
ALWAYS_INLINE void transposeByteLanes(UInt64 * lanes, std::index_sequence<i...>)
{
    UInt8x64 vec;
    memcpy(&vec, lanes, sizeof(vec));
    vec = __builtin_shufflevector(vec, vec, (8 * (i % 8) + i / 8)...);
    memcpy(lanes, &vec, sizeof(vec));
}

inline ALWAYS_INLINE void transposeByteLanes(UInt64 * lanes) { transposeByteLanes(lanes, std::make_index_sequence<64>{}); }

/// The same index exchange one level down: bit 8 * j + b of a lane moves to 8 * b + j, via three
/// delta swaps (Hacker's Delight 7-3). Also self-inverse.
inline ALWAYS_INLINE UInt64 transposeBitsInLane(UInt64 lane)
{
    lane = (lane & 0xAA55AA55AA55AA55ULL) | ((lane & 0x00AA00AA00AA00AAULL) << 7) | ((lane >> 7) & 0x00AA00AA00AA00AAULL);
    lane = (lane & 0xCCCC3333CCCC3333ULL) | ((lane & 0x0000CCCC0000CCCCULL) << 14) | ((lane >> 14) & 0x0000CCCC0000CCCCULL);
    lane = (lane & 0xF0F0F0F00F0F0F0FULL) | ((lane & 0x00000000F0F0F0F0ULL) << 28) | ((lane >> 28) & 0x00000000F0F0F0F0ULL);
    return lane;
}

inline ALWAYS_INLINE void transpose64x8(UInt64 * src_dst)
{
    /// A 64x8 bit transpose is the per-lane bit transpose followed by the byte transpose across
    /// lanes; applying the two passes in the opposite order inverts it, which is what
    /// `reverseTranspose64x8` below does. The byte pass is shared with the matrix transposes.
    for (UInt32 lane = 0; lane < 8; ++lane)
        src_dst[lane] = transposeBitsInLane(src_dst[lane]);
    transposeByteLanes(src_dst);
}

inline ALWAYS_INLINE void reverseTranspose64x8(UInt64 * src_dst)
{
    transposeByteLanes(src_dst);
    UInt64 lanes[8];
    memcpy(lanes, src_dst, sizeof(lanes));
    for (auto & lane : lanes)
        lane = transposeBitsInLane(lane);
    memcpy(src_dst, lanes, sizeof(lanes));
}

/// A full matrix of 8-byte values goes through the byte shuffle eight values at a time. One
/// iteration transposes the 8 columns whose bytes occupy one 64-byte group, then spreads the
/// resulting rows across the eight matrix lines they belong to. Other sizes and tails fall back to
/// the scalar column loop.
template <typename T>
ALWAYS_INLINE void transposeMatrixBytes(const T * src, UInt64 * matrix, UInt32 tail)
{
    if constexpr (sizeof(T) == sizeof(UInt64))
    {
        if (tail == 64)
        {
            auto * matrix8 = reinterpret_cast<unsigned char *>(matrix);
            for (UInt32 group = 0; group < 8; ++group)
            {
                UInt64 rows[8];
                memcpy(rows, src + 8 * group, sizeof(rows));
                transposeByteLanes(rows);
                for (UInt32 byte = 0; byte < 8; ++byte)
                    memcpy(matrix8 + 64 * byte + 8 * group, &rows[byte], sizeof(UInt64));
            }
            return;
        }
    }
    scalar::transposeMatrixBytes(src, matrix, tail);
}

/// A full matrix of 8-byte values goes through the byte shuffle eight values at a time, about twice
/// as fast as `reverseTransposeBytes` on NEON. Other sizes and tails fall back to the scalar loop.
template <typename T>
ALWAYS_INLINE void
reverseTransposeMatrixBytes(const UInt64 * matrix, char * dst, UInt32 tail, T common_negative, T common_positive, T sign_bit)
{
    if constexpr (sizeof(T) == sizeof(UInt64))
    {
        if (tail == 64)
        {
            for (UInt32 group = 0; group < 8; ++group)
            {
                UInt64 rows[8];
                for (UInt32 byte = 0; byte < 8; ++byte)
                    rows[byte] = matrix[8 * byte + group];
                transposeByteLanes(rows);
                for (UInt32 row = 0; row < 8; ++row)
                {
                    T value = restoreCommonBits(static_cast<T>(rows[row]), common_negative, common_positive, sign_bit);
                    unalignedStore<T>(dst + row * sizeof(T), value);
                }
                dst += 8 * sizeof(T);
            }
            return;
        }
    }
    scalar::reverseTransposeMatrixBytes(matrix, dst, tail, common_negative, common_positive, sign_bit);
}

/// A full matrix of the byte variant stores `num_bits / 8` rows of 64 bytes, row k holding byte k of every value, then the
/// `num_bits % 8` bit planes of the next byte. `reverseTransposeByteRows` reads the rows in place and interleaves them into
/// values sixteen at a time.
namespace byte_rows
{

alignas(64) inline constexpr UInt8 zero_row[64] = {};

/// The lanes of the low (high) halves of `a` and `b`, interleaved: a0 b0 a1 b1 ... As the build is little-endian,
/// each pair is one lane of twice the width with the lane of `a` in its low half.
inline ALWAYS_INLINE UInt16x8 zipLow(const UInt8x16 & a, const UInt8x16 & b)
{
    return std::bit_cast<UInt16x8>(__builtin_shufflevector(a, b, 0, 16, 1, 17, 2, 18, 3, 19, 4, 20, 5, 21, 6, 22, 7, 23));
}

inline ALWAYS_INLINE UInt16x8 zipHigh(const UInt8x16 & a, const UInt8x16 & b)
{
    return std::bit_cast<UInt16x8>(__builtin_shufflevector(a, b, 8, 24, 9, 25, 10, 26, 11, 27, 12, 28, 13, 29, 14, 30, 15, 31));
}

inline ALWAYS_INLINE UInt32x4 zipLow(const UInt16x8 & a, const UInt16x8 & b)
{
    return std::bit_cast<UInt32x4>(__builtin_shufflevector(a, b, 0, 8, 1, 9, 2, 10, 3, 11));
}

inline ALWAYS_INLINE UInt32x4 zipHigh(const UInt16x8 & a, const UInt16x8 & b)
{
    return std::bit_cast<UInt32x4>(__builtin_shufflevector(a, b, 4, 12, 5, 13, 6, 14, 7, 15));
}

inline ALWAYS_INLINE UInt64x2 zipLow(const UInt32x4 & a, const UInt32x4 & b)
{
    return std::bit_cast<UInt64x2>(__builtin_shufflevector(a, b, 0, 4, 1, 5));
}

inline ALWAYS_INLINE UInt64x2 zipHigh(const UInt32x4 & a, const UInt32x4 & b)
{
    return std::bit_cast<UInt64x2>(__builtin_shufflevector(a, b, 2, 6, 3, 7));
}

/// Byte `num_bits / 8` of values 16 * chunk .. 16 * chunk + 15, from its `part` stored bit planes. Bit i of plane p is
/// bit p of value i, so plane bytes 2 * chunk and 2 * chunk + 1 hold these values.
template <UInt32 part, size_t chunk>
ALWAYS_INLINE UInt8x16 partialByteOfValues(const UInt8x8 (&planes)[part])
{
    constexpr UInt8x16 bit_of_value = {1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128};
    constexpr UInt8x16 one = {1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1};
    constexpr size_t low = 2 * chunk;
    constexpr size_t high = 2 * chunk + 1;

    UInt8x16 byte = {};
#pragma clang loop unroll(full)
    for (UInt32 p = 0; p < part; ++p)
    {
        const UInt8x16 plane_bytes = __builtin_shufflevector(
            planes[p], planes[p], low, low, low, low, low, low, low, low, high, high, high, high, high, high, high, high);
        UInt8x16 is_set;
        SIMD::nonZero(UInt8x16(plane_bytes & bit_of_value), is_set);
        const UInt8x16 bit = one << p;
        byte = (is_set & bit) | (byte & ~bit);
    }
    return byte;
}

template <UInt32 part, size_t... chunk>
ALWAYS_INLINE void partialByteRow(const char * src, UInt8 * row, std::index_sequence<chunk...>)
{
    UInt8x8 planes[part];
#pragma clang loop unroll(full)
    for (UInt32 p = 0; p < part; ++p)
        SIMD::load(planes[p], src + p * sizeof(UInt64));
    (SIMD::store(row + 16 * chunk, partialByteOfValues<part, chunk>(planes)), ...);
}

/// `T64Transpose::restoreCommonBits` for the values in a vector.
template <typename T, typename Vector>
ALWAYS_INLINE Vector restoreCommonBits(
    const Vector & values,
    const Vector & common_negative,
    [[maybe_unused]] const Vector & common_positive,
    [[maybe_unused]] const Vector & sign_bit,
    [[maybe_unused]] bool has_sign)
{
    if constexpr (std::is_signed_v<T>)
    {
        if (has_sign)
        {
            /// All ones in the values whose stored sign bit is set.
            Vector negative;
            SIMD::nonZero(Vector(values & sign_bit), negative);
            return values | (negative & common_negative) | (~negative & common_positive);
        }
    }
    return values | common_negative;
}

/// The values of a full matrix from their byte rows, sixteen at a time, with the common high bits restored.
template <typename T>
ALWAYS_INLINE void valuesFromRows(const UInt8 * const * rows, char * dst, T common_negative, T common_positive, T sign_bit)
{
    constexpr UInt32 row_size = 64;
    const bool has_sign = sign_bit != 0;

    if constexpr (sizeof(T) == 8)
    {
        const UInt64x2 negative_bits = UInt64x2{} + static_cast<UInt64>(common_negative);
        const UInt64x2 positive_bits = UInt64x2{} + static_cast<UInt64>(common_positive);
        const UInt64x2 sign_bits = UInt64x2{} + static_cast<UInt64>(sign_bit);
        for (UInt32 col = 0; col < row_size; col += 16)
        {
            UInt8x16 bytes[8];
            for (UInt32 k = 0; k < 8; ++k)
                SIMD::load(bytes[k], rows[k] + col);
            /// Bytes 2k and 2k + 1 of values col .. col + 7 (low) and col + 8 .. col + 15 (high).
            UInt16x8 low[4];
            UInt16x8 high[4];
            for (UInt32 k = 0; k < 4; ++k)
            {
                low[k] = zipLow(bytes[2 * k], bytes[2 * k + 1]);
                high[k] = zipHigh(bytes[2 * k], bytes[2 * k + 1]);
            }
            /// Bytes 0..3 and 4..7 of four values each.
            const UInt32x4 low_bytes[4] = {zipLow(low[0], low[1]), zipHigh(low[0], low[1]), zipLow(high[0], high[1]), zipHigh(high[0], high[1])};
            const UInt32x4 high_bytes[4] = {zipLow(low[2], low[3]), zipHigh(low[2], low[3]), zipLow(high[2], high[3]), zipHigh(high[2], high[3])};
            /// Two whole values per vector, in order.
            for (UInt32 k = 0; k < 4; ++k)
            {
                const UInt64x2 first = zipLow(low_bytes[k], high_bytes[k]);
                const UInt64x2 second = zipHigh(low_bytes[k], high_bytes[k]);
                SIMD::store(dst + (col + 4 * k) * sizeof(T), restoreCommonBits<T>(first, negative_bits, positive_bits, sign_bits, has_sign));
                SIMD::store(dst + (col + 4 * k + 2) * sizeof(T), restoreCommonBits<T>(second, negative_bits, positive_bits, sign_bits, has_sign));
            }
        }
    }
    else if constexpr (sizeof(T) == 4)
    {
        const UInt32x4 negative_bits = UInt32x4{} + static_cast<UInt32>(common_negative);
        const UInt32x4 positive_bits = UInt32x4{} + static_cast<UInt32>(common_positive);
        const UInt32x4 sign_bits = UInt32x4{} + static_cast<UInt32>(sign_bit);
        for (UInt32 col = 0; col < row_size; col += 16)
        {
            UInt8x16 bytes[4];
            for (UInt32 k = 0; k < 4; ++k)
                SIMD::load(bytes[k], rows[k] + col);
            const UInt16x8 low[2] = {zipLow(bytes[0], bytes[1]), zipLow(bytes[2], bytes[3])};
            const UInt16x8 high[2] = {zipHigh(bytes[0], bytes[1]), zipHigh(bytes[2], bytes[3])};
            /// Four whole values per vector, in order.
            const UInt32x4 values[4] = {zipLow(low[0], low[1]), zipHigh(low[0], low[1]), zipLow(high[0], high[1]), zipHigh(high[0], high[1])};
            for (UInt32 k = 0; k < 4; ++k)
                SIMD::store(dst + (col + 4 * k) * sizeof(T), restoreCommonBits<T>(values[k], negative_bits, positive_bits, sign_bits, has_sign));
        }
    }
    else
    {
        const UInt16x8 negative_bits = UInt16x8{} + static_cast<UInt16>(common_negative);
        const UInt16x8 positive_bits = UInt16x8{} + static_cast<UInt16>(common_positive);
        const UInt16x8 sign_bits = UInt16x8{} + static_cast<UInt16>(sign_bit);
        for (UInt32 col = 0; col < row_size; col += 16)
        {
            UInt8x16 bytes[2];
            SIMD::load(bytes[0], rows[0] + col);
            SIMD::load(bytes[1], rows[1] + col);
            /// Eight whole values per vector, in order.
            const UInt16x8 values[2] = {zipLow(bytes[0], bytes[1]), zipHigh(bytes[0], bytes[1])};
            for (UInt32 k = 0; k < 2; ++k)
                SIMD::store(dst + (col + 8 * k) * sizeof(T), restoreCommonBits<T>(values[k], negative_bits, positive_bits, sign_bits, has_sign));
        }
    }
}

}

/// A full matrix (64 values of a 2, 4 or 8 byte type) of the byte variant with `8 < num_bits <= 8 * sizeof(T)`.
template <typename T>
ALWAYS_INLINE void reverseTransposeByteRows(const char * src, char * dst, UInt32 num_bits, T common_negative, T common_positive, T sign_bit)
{
    static_assert(sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8);
    constexpr UInt32 row_size = 64;
    const UInt32 full_bytes = num_bits / 8;
    const UInt32 part_bits = num_bits % 8;
    chassert(num_bits > 8 && num_bits <= 8 * sizeof(T));

    /// Byte k of the values: a stored row, the row rebuilt from the bit planes, or zeros above `num_bits`.
    const UInt8 * rows[sizeof(T)];
    for (UInt32 k = 0; k < sizeof(T); ++k)
        rows[k] = k < full_bytes ? reinterpret_cast<const UInt8 *>(src) + k * row_size : byte_rows::zero_row;

    alignas(64) UInt8 partial_row[row_size];
    if (part_bits)
    {
        const char * planes = src + full_bytes * row_size;
        constexpr auto chunks = std::make_index_sequence<row_size / 16>{};
        switch (part_bits)
        {
            case 1: byte_rows::partialByteRow<1>(planes, partial_row, chunks); break;
            case 2: byte_rows::partialByteRow<2>(planes, partial_row, chunks); break;
            case 3: byte_rows::partialByteRow<3>(planes, partial_row, chunks); break;
            case 4: byte_rows::partialByteRow<4>(planes, partial_row, chunks); break;
            case 5: byte_rows::partialByteRow<5>(planes, partial_row, chunks); break;
            case 6: byte_rows::partialByteRow<6>(planes, partial_row, chunks); break;
            default: byte_rows::partialByteRow<7>(planes, partial_row, chunks); break;
        }
        rows[full_bytes] = partial_row;
    }

    byte_rows::valuesFromRows<T>(rows, dst, common_negative, common_positive, sign_bit);
}

}
#endif

/// Compile-time selection of the production kernels. Callers inline the chosen implementation.
#if T64_CODEC_SIMD_TRANSPOSE
namespace active = simd;
#else
namespace active = scalar;
#endif

}
