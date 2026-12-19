/** This file is derived from the `minlz` crate, the implementation of MinLZ in Rust
  * (https://github.com/minio/minlz-rs), whose files have this notice:
  *
  * Copyright 2026 MinIO Inc.
  *
  * Licensed under the Apache License, Version 2.0 (the "License");
  * you may not use this file except in compliance with the License.
  * You may obtain a copy of the License at
  *
  *     http://www.apache.org/licenses/LICENSE-2.0
  *
  * Unless required by applicable law or agreed to in writing, software
  * distributed under the License is distributed on an "AS IS" BASIS,
  * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  * See the License for the specific language governing permissions and
  * limitations under the License.
  *
  * The code was ported to C++ and changed for ClickHouse.
  */

#include <Compression/MinLZSIMDBlock.h>

#include <Compression/MinLZ.h>
#include <Compression/MinLZPivco.h>

#include <Common/TargetSpecific.h>

#include <base/defines.h>
#include <base/simd.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>

/// `MINLZ_FORCE_GENERIC_KERNELS` is for the tests only: it builds the portable kernels on every architecture.
#if CH_SIMD_ARM && !defined(MINLZ_FORCE_GENERIC_KERNELS)
#    include <arm_neon.h>
#    define MINLZ_SIMD_NEON 1
#else
#    define MINLZ_SIMD_NEON 0
#endif

/// The kernels for x86-64 need AVX2, which the usual build for x86-64 has (its baseline is x86-64-v3).
/// A build for older CPUs gets the portable kernels: the kernels are chosen when the code is compiled.
#if defined(__AVX2__) && !defined(MINLZ_FORCE_GENERIC_KERNELS)
#    include <immintrin.h>
#    define MINLZ_SIMD_AVX2 1
#else
#    define MINLZ_SIMD_AVX2 0
#endif

/// The kernels for x86-64 with AVX-512 are compiled for the level `TargetArch::x86_64_icelake` whatever the baseline
/// of the build is, and are chosen when the code runs: see `executeFast` and the statistics of the streams.
#if USE_X86_64_MULTITARGET_CODE && !defined(MINLZ_FORCE_GENERIC_KERNELS)
#    include <immintrin.h>
#    define MINLZ_SIMD_AVX512 1
#else
#    define MINLZ_SIMD_AVX512 0
#endif

/** The decoder of SIMD blocks, a port of the decoder of the `minlz` crate ("the reference"):
  * `block/simd/decode.rs` (the sections, the records, the tables, the checks),
  * `block/simd/exec.rs` (the loops that run the operations), `block/simd/exec_neon.rs`, `block/simd/exec_avx2.rs`
  * and `block/simd/exec_avx512.rs`.
  *
  * The layout of a block, from its flags byte (SPEC_SIMD.md):
  *
  *     flags | LZ section | literal section | L
  *
  * Both sections are `data | records | R`. L and R are sizes written backwards after what they measure, so the block
  * is read from its end. The LZ section is a sequence of chunks of up to 65535 operations; a chunk is five streams
  * (tokens, literal lengths, offset symbols, escapes, raw bits of the offsets), and its record says how each stream
  * is stored: as is, or as a pivco block, with a new Huffman table or with the previous table of the stream.
  * The literal section is a sequence of blocks of up to 65535 literals, stored in the same ways.
  *
  * An operation is: copy literals, then copy a match from an offset back. The token has the two flags
  * (the operation has literals, the offset is the previous one) and the length of the match.
  *
  * How the block is decoded:
  * - The streams of a chunk are decoded and checked as a whole before the operations run: the tokens say how many
  *   values every other stream must have and, with the lengths, how many bytes the chunk writes. So the loops that
  *   run the operations check nothing about the streams and the output.
  * - The operations run in a fast loop that copies literals and matches in pieces of 32 bytes, and therefore reads
  *   and writes up to 32 bytes past what an operation needs. The destination has nothing after it, so the fast loop
  *   only runs the operations that end at least 32 bytes before the end of the destination, and a careful loop runs
  *   the rest of the block byte by byte. What the fast loop reads past the output position is whatever the destination
  *   held (it is not initialized), but such bytes only go to places that a later operation writes again.
  * - The literals are decoded block by block, right before the chunk that needs them.
  *
  * What differs from the reference:
  * - The reference keeps its buffers in a decoder that a thread reuses, of the largest size that a chunk can need.
  *   Here the scratch memory is measured for the block and taken from what the caller gives, which grows
  *   to what the largest block needed: see `BlockDecoder` and `Scratch`.
  * - The reference fills the destination with zeros first, because its fast loops load bytes past the output
  *   position. Here the destination is not initialized: nothing that is decided or written for good depends
  *   on such bytes. The literals that are stored as is and follow the last operation are copied straight
  *   from the block to their place.
  * - The NEON loop tests the rare cases of an operation in another order, and it takes the bytes of a match
  *   that continues a run with a short period from registers and not from the destination: see `executeNEON`.
  *   The reference also has loops that take one operation at a time; only the loops that take 8 are ported.
  *   The loop for x86-64 with AVX2 is the NEON loop with other vectors, see `executeAVX2`: the AVX2 loop
  *   of the reference takes one operation at a time.
  *   The loop for x86-64 with AVX-512 takes the operations 64 at a time and finds their literal lengths and offsets
  *   with vectors, as the AVX-512 loop of the reference does, and then runs each operation as the NEON loop does:
  *   see `executeAVX512`.
  * - The checksum of the data that the reference can compute while it decodes is not ported.
  */
namespace DB::MinLZ::SIMDBlock
{

namespace
{

/// How far the fast loops write past the end of an operation, and read past the literals of an operation.
constexpr size_t SLACK = 32;
/// The number of readable bytes after the decoded streams and literals.
constexpr size_t PADDING = 64;

constexpr UInt64 ONES = 0x0101010101010101ULL;
constexpr UInt64 LOW_BITS = 0x7F7F7F7F7F7F7F7FULL;
constexpr UInt64 HIGH_BITS = 0x8080808080808080ULL;

/// The numbers of the format are little-endian, and so are the words that the loops take as 8 bytes of a stream
/// (the byte i of the memory is the bits from 8 * i): a plain load where the CPU is little-endian.
ALWAYS_INLINE UInt64 load64(const UInt8 * p) { return unalignedLoadLittleEndian<UInt64>(p); }

/// A multiplication that keeps the lower 64 bits on purpose: sums of the bytes of a word.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 multiplyWithWraparound(UInt64 a, UInt64 b) { return a * b; }

ALWAYS_INLINE size_t countBits(UInt64 x) { return static_cast<size_t>(std::popcount(x)); }

/// Reads a varint at [begin, end). Returns its size, or 0 if there is no valid varint.
/// A varint is at most 10 bytes, and the tenth byte has one bit.
ALWAYS_INLINE size_t readVarint(const UInt8 * begin, const UInt8 * end, UInt64 & value)
{
    constexpr size_t MAX_VARINT_SIZE = 10;
    const size_t available = std::min(static_cast<size_t>(end - begin), MAX_VARINT_SIZE);
    UInt64 x = 0;
    UInt32 shift = 0;
    for (size_t i = 0; i < available; ++i)
    {
        const UInt8 byte = begin[i];
        if (byte < 0x80)
        {
            if (i == MAX_VARINT_SIZE - 1 && byte > 1)
                return 0;
            value = x | (static_cast<UInt64>(byte) << shift);
            return i + 1;
        }
        x |= static_cast<UInt64>(byte & 0x7F) << shift;
        shift += 7;
    }
    return 0;
}


/// The output position, the position in the literals, the offset of the previous match,
/// and whether an operation was not valid: the loops run such operations too, inside the buffers.
struct State
{
    size_t output_position = 0;
    size_t literal_position = 0;
    size_t repeat_offset = 1;
    bool invalid = false;
};

/// The positions in the streams of a chunk between two operations.
struct Cursors
{
    size_t literal_lengths = 0;
    size_t offset_symbols = 0;
    size_t escapes = 0;
    size_t raw_bits = 0;
};

/** The streams of a chunk, decoded and counted.
  *
  * What the loops may read, whatever the values are:
  * - `tokens`: 7 bytes past the last token (the batches of the NEON and AVX2 loops load 8 tokens);
  * - `literal_lengths` and `offset_symbols`: 8 bytes past the last value;
  * - `escapes`: only the values;
  * - `raw`: 8 bytes from the byte of every bit position up to `num_raw_bits`.
  * A stream that is decoded into scratch memory has `PADDING` bytes after its values. A stream that is stored
  * as is, is read in place, and at least 9 bytes of the block follow the data of every chunk: the 6 or more bytes
  * of its record, the size of the records, and the literal section and the size of the LZ section, of at least
  * one byte each.
  * The bytes after the values must not change the output.
  * The loop with AVX-512 reads only the values of the streams, and of `raw` only its `(num_raw_bits + 7) / 8` bytes.
  */
struct Chunk
{
    const UInt8 * tokens = nullptr;
    const UInt8 * literal_lengths = nullptr;
    const UInt8 * offset_symbols = nullptr;
    const UInt8 * escapes = nullptr;
    const UInt8 * raw = nullptr;
    size_t num_tokens = 0;
    size_t num_literal_lengths = 0;
    size_t num_offset_symbols = 0;
    size_t num_escapes = 0;
    size_t num_raw_bits = 0;
    /// The first 32 literals of every operation are stored as differences.
    bool delta = false;
    /// Offsets below the length of the match are raised to it (to 32 for longer matches), so that copying 32 bytes
    /// at a time needs no test for a match that overlaps its output.
    bool no_overlap = false;
};


/// The statistics of the streams. Each has a vector kernel that processes the largest part of the stream that is
/// a whole number of vectors and returns its size; the rest is counted 8 bytes at a time, then byte by byte.

struct TokenStatistics
{
    /// The sum of the match length codes: what the matches write, without the escapes.
    size_t match_codes = 0;
    size_t with_literals = 0;
    size_t repeats = 0;
    /// The number of matches with an escape.
    size_t escapes = 0;
    /// No token is above 135.
    bool valid = true;
};

struct LengthStatistics
{
    size_t sum = 0;
    /// The number of lengths with an escape (33).
    size_t escapes = 0;
    /// Every length is from 1 to 33.
    bool valid = true;
};

struct OffsetStatistics
{
    size_t raw_bits = 0;
    /// Every symbol is from 1 to 175.
    bool valid = true;
};

#if MINLZ_SIMD_NEON

ALWAYS_INLINE uint8x16_t loadVector(const UInt8 * p) { return vld1q_u8(reinterpret_cast<const uint8_t *>(p)); }

/// For every 16 bytes of the data, `function` gives one vector whose bytes are reduced to their maximum,
/// and N vectors whose bytes are summed. `size` is a multiple of 16.
/// The sums go through lanes of 16 bits, which hold the sums of pairs of bytes of 128 vectors.
template <size_t N, typename Function>
ALWAYS_INLINE UInt8 sumVectors(const UInt8 * data, size_t size, size_t * sums, Function && function)
{
    uint8x16_t maximum = vdupq_n_u8(0);
    uint32x4_t totals[N];
    for (size_t n = 0; n < N; ++n)
        totals[n] = vdupq_n_u32(0);

    constexpr size_t RUN = 16 * 128;
    for (size_t start = 0; start < size; start += RUN)
    {
        const size_t end = std::min(size, start + RUN);
        uint16x8_t partial[N];
        for (size_t n = 0; n < N; ++n)
            partial[n] = vdupq_n_u16(0);
        for (size_t i = start; i < end; i += 16)
        {
            uint8x16_t summands[N];
            maximum = vmaxq_u8(maximum, function(loadVector(data + i), summands));
            for (size_t n = 0; n < N; ++n)
                partial[n] = vpadalq_u8(partial[n], summands[n]);
        }
        for (size_t n = 0; n < N; ++n)
            totals[n] = vpadalq_u16(totals[n], partial[n]);
    }
    for (size_t n = 0; n < N; ++n)
        sums[n] = vaddlvq_u32(totals[n]);
    return vmaxvq_u8(maximum);
}

size_t tokenStatisticsOfVectors(const UInt8 * tokens, size_t count, TokenStatistics & result)
{
    const size_t size = count & ~static_cast<size_t>(15);
    const uint8x16_t one = vdupq_n_u8(1);
    const uint8x16_t two = vdupq_n_u8(2);
    const uint8x16_t four = vdupq_n_u8(4);
    size_t sums[4];
    const UInt8 maximum = sumVectors<4>(tokens, size, sums, [&](uint8x16_t v, uint8x16_t * summands) ALWAYS_INLINE
    {
        summands[0] = vshrq_n_u8(v, 2);
        summands[1] = vandq_u8(v, two);
        summands[2] = vandq_u8(v, one);
        /// The match length code 33 has the bits 7 and 2 of the token.
        summands[3] = vandq_u8(vandq_u8(v, vshrq_n_u8(v, 5)), four);
        return v;
    });
    result.match_codes = sums[0];
    result.with_literals = sums[1] >> 1;
    result.repeats = sums[2];
    result.escapes = sums[3] >> 2;
    result.valid = maximum <= 135;
    return size;
}

size_t lengthStatisticsOfVectors(const UInt8 * lengths, size_t count, LengthStatistics & result)
{
    const size_t size = count & ~static_cast<size_t>(15);
    const uint8x16_t one = vdupq_n_u8(1);
    const uint8x16_t escape = vdupq_n_u8(33);
    size_t sums[2];
    const UInt8 maximum = sumVectors<2>(lengths, size, sums, [&](uint8x16_t v, uint8x16_t * summands) ALWAYS_INLINE
    {
        summands[0] = v;
        summands[1] = vandq_u8(vceqq_u8(v, escape), one);
        /// 0 wraps around to 255, so the lengths from 1 to 33 are at most 32.
        return vsubq_u8(v, one);
    });
    result.sum = sums[0];
    result.escapes = sums[1];
    result.valid = maximum <= 32;
    return size;
}

size_t offsetStatisticsOfVectors(const UInt8 * symbols, size_t count, OffsetStatistics & result)
{
    const size_t size = count & ~static_cast<size_t>(15);
    const uint8x16_t one = vdupq_n_u8(1);
    size_t sums[1];
    const UInt8 maximum = sumVectors<1>(symbols, size, sums, [&](uint8x16_t v, uint8x16_t * summands) ALWAYS_INLINE
    {
        /// The raw bits of a symbol are max(symbol >> 3, 1) - 1.
        summands[0] = vmaxq_u8(vshrq_n_u8(v, 3), one);
        return vsubq_u8(v, one);
    });
    result.raw_bits = sums[0] - size;
    result.valid = maximum <= 174;
    return size;
}

#elif MINLZ_SIMD_AVX2

/// The same statistics with AVX2, 32 bytes at a time.

ALWAYS_INLINE __m256i load256(const UInt8 * p) { return _mm256_loadu_si256(reinterpret_cast<const __m256i_u *>(p)); }
ALWAYS_INLINE void store256(UInt8 * p, __m256i v) { _mm256_storeu_si256(reinterpret_cast<__m256i_u *>(p), v); }
ALWAYS_INLINE __m256i repeatByte(UInt8 value) { return _mm256_set1_epi8(static_cast<char>(value)); }

/// For every 32 bytes of the data, `function` gives N vectors whose bytes are summed, and one vector whose bytes
/// must be at most `limit`: the result says whether all of them are. `size` is a multiple of 32.
/// The sums of every 8 bytes are added in lanes of 64 bits.
template <size_t N, typename Function>
ALWAYS_INLINE bool sumVectors(const UInt8 * data, size_t size, UInt8 limit, size_t * sums, Function && function)
{
    const __m256i zero = _mm256_setzero_si256();
    __m256i maximum = zero;
    __m256i totals[N];
    for (size_t n = 0; n < N; ++n)
        totals[n] = zero;

    for (size_t i = 0; i < size; i += 32)
    {
        __m256i summands[N];
        maximum = _mm256_max_epu8(maximum, function(load256(data + i), summands));
        for (size_t n = 0; n < N; ++n)
            totals[n] = _mm256_add_epi64(totals[n], _mm256_sad_epu8(summands[n], zero));
    }

    for (size_t n = 0; n < N; ++n)
    {
        const __m128i halves = _mm_add_epi64(_mm256_castsi256_si128(totals[n]), _mm256_extracti128_si256(totals[n], 1));
        sums[n] = static_cast<size_t>(_mm_cvtsi128_si64(halves)) + static_cast<size_t>(_mm_extract_epi64(halves, 1));
    }
    /// What the maximum has above the limit, without wraparound: all zeros if no byte is above it.
    const __m256i above = _mm256_subs_epu8(maximum, repeatByte(limit));
    return _mm256_testz_si256(above, above) != 0;
}

/// The shifts are of lanes of 16 bits (x86-64 has none of bytes): the masks drop what a byte gets from its neighbour.
size_t tokenStatisticsOfVectors(const UInt8 * tokens, size_t count, TokenStatistics & result)
{
    const size_t size = count & ~static_cast<size_t>(31);
    const __m256i one = repeatByte(1);
    const __m256i two = repeatByte(2);
    const __m256i four = repeatByte(4);
    const __m256i code = repeatByte(0x3F);
    size_t sums[4];
    result.valid = sumVectors<4>(tokens, size, 135, sums, [&](__m256i v, __m256i * summands) ALWAYS_INLINE
    {
        summands[0] = _mm256_and_si256(_mm256_srli_epi16(v, 2), code);
        summands[1] = _mm256_and_si256(v, two);
        summands[2] = _mm256_and_si256(v, one);
        /// The match length code 33 has the bits 7 and 2 of the token.
        summands[3] = _mm256_and_si256(_mm256_and_si256(v, _mm256_srli_epi16(v, 5)), four);
        return v;
    });
    result.match_codes = sums[0];
    result.with_literals = sums[1] >> 1;
    result.repeats = sums[2];
    result.escapes = sums[3] >> 2;
    return size;
}

size_t lengthStatisticsOfVectors(const UInt8 * lengths, size_t count, LengthStatistics & result)
{
    const size_t size = count & ~static_cast<size_t>(31);
    const __m256i one = repeatByte(1);
    const __m256i escape = repeatByte(33);
    size_t sums[2];
    result.valid = sumVectors<2>(lengths, size, 32, sums, [&](__m256i v, __m256i * summands) ALWAYS_INLINE
    {
        summands[0] = v;
        summands[1] = _mm256_and_si256(_mm256_cmpeq_epi8(v, escape), one);
        /// 0 wraps around to 255, so the lengths from 1 to 33 are at most 32.
        return _mm256_sub_epi8(v, one);
    });
    result.sum = sums[0];
    result.escapes = sums[1];
    return size;
}

size_t offsetStatisticsOfVectors(const UInt8 * symbols, size_t count, OffsetStatistics & result)
{
    const size_t size = count & ~static_cast<size_t>(31);
    const __m256i one = repeatByte(1);
    const __m256i five_bits = repeatByte(0x1F);
    size_t sums[1];
    result.valid = sumVectors<1>(symbols, size, 174, sums, [&](__m256i v, __m256i * summands) ALWAYS_INLINE
    {
        /// The raw bits of a symbol are max(symbol >> 3, 1) - 1.
        summands[0] = _mm256_max_epu8(_mm256_and_si256(_mm256_srli_epi16(v, 3), five_bits), one);
        return _mm256_sub_epi8(v, one);
    });
    result.raw_bits = sums[0] - size;
    return size;
}

#else

ALWAYS_INLINE size_t tokenStatisticsOfVectors(const UInt8 *, size_t, TokenStatistics &) { return 0; }
ALWAYS_INLINE size_t lengthStatisticsOfVectors(const UInt8 *, size_t, LengthStatistics &) { return 0; }
ALWAYS_INLINE size_t offsetStatisticsOfVectors(const UInt8 *, size_t, OffsetStatistics &) { return 0; }

#endif

#if MINLZ_SIMD_AVX512

BEGIN_X86_64_ICELAKE_SPECIFIC_CODE

/// The same statistics with AVX-512, 64 bytes at a time: ports of `tok_stats_avx512`, `ll_stats_avx512` and
/// `off_stats_avx512` of the reference. They count a whole stream, which may be empty, and read only its bytes:
/// the last vector is loaded with a mask, and a load with a mask does not touch the memory of the bytes
/// that the mask leaves out.

/// Calls `function` for every 64 bytes of the data, with the bytes as a vector, where the bytes after the end
/// of the data are zero, and with the mask of the bytes that are in the data.
template <typename Function>
ALWAYS_INLINE void forEachVectorAVX512(const UInt8 * data, size_t size, Function && function)
{
    for (size_t i = 0; i < size; i += 64)
    {
        const __mmask64 in_data = _bzhi_u64(~UInt64(0), static_cast<UInt32>(std::min<size_t>(size - i, 64)));
        function(_mm512_maskz_loadu_epi8(in_data, data + i), in_data);
    }
}

/// The sum of the 8 lanes of 64 bits.
ALWAYS_INLINE size_t sumOfLanesAVX512(__m512i lanes) { return static_cast<size_t>(_mm512_reduce_add_epi64(lanes)); }

/// The shifts are of lanes of 16 bits: the masks drop what a byte gets from its neighbour. A zero byte adds nothing
/// to any of the sums, and is a valid token.
void tokenStatisticsAVX512(const UInt8 * tokens, size_t count, TokenStatistics & result)
{
    const __m512i zero = _mm512_setzero_si512();
    const __m512i one = _mm512_set1_epi8(1);
    const __m512i two = _mm512_set1_epi8(2);
    const __m512i four = _mm512_set1_epi8(4);
    const __m512i code = _mm512_set1_epi8(0x3F);
    const __m512i largest = _mm512_set1_epi8(static_cast<char>(135));
    __m512i match_codes = zero;
    __m512i with_literals = zero;
    __m512i repeats = zero;
    __m512i escapes = zero;
    __mmask64 above = 0;
    forEachVectorAVX512(tokens, count, [&](__m512i v, __mmask64) ALWAYS_INLINE
    {
        match_codes = _mm512_add_epi64(match_codes, _mm512_sad_epu8(_mm512_and_si512(_mm512_srli_epi16(v, 2), code), zero));
        with_literals = _mm512_add_epi64(with_literals, _mm512_sad_epu8(_mm512_and_si512(v, two), zero));
        repeats = _mm512_add_epi64(repeats, _mm512_sad_epu8(_mm512_and_si512(v, one), zero));
        /// The match length code 33 has the bits 7 and 2 of the token.
        const __m512i escape = _mm512_and_si512(_mm512_and_si512(v, _mm512_srli_epi16(v, 5)), four);
        escapes = _mm512_add_epi64(escapes, _mm512_sad_epu8(escape, zero));
        above |= _mm512_cmpgt_epu8_mask(v, largest);
    });
    result.match_codes = sumOfLanesAVX512(match_codes);
    result.with_literals = sumOfLanesAVX512(with_literals) >> 1;
    result.repeats = sumOfLanesAVX512(repeats);
    result.escapes = sumOfLanesAVX512(escapes) >> 2;
    result.valid = above == 0;
}

/// The sum is exact for any bytes, as that of `lengthStatistics` is.
void lengthStatisticsAVX512(const UInt8 * lengths, size_t count, LengthStatistics & result)
{
    const __m512i zero = _mm512_setzero_si512();
    const __m512i escape = _mm512_set1_epi8(static_cast<char>(MAX_LENGTH + 1));
    __m512i sum = zero;
    size_t escapes = 0;
    __mmask64 bad = 0;
    forEachVectorAVX512(lengths, count, [&](__m512i v, __mmask64 in_data) ALWAYS_INLINE
    {
        sum = _mm512_add_epi64(sum, _mm512_sad_epu8(v, zero));
        escapes += countBits(_mm512_cmpeq_epi8_mask(v, escape));
        /// Above 33, and zero: only the bytes of the data, because the bytes after its end are zero.
        bad |= _mm512_cmpgt_epu8_mask(v, escape) | _mm512_mask_testn_epi8_mask(in_data, v, v);
    });
    result.sum = sumOfLanesAVX512(sum);
    result.escapes = escapes;
    result.valid = bad == 0;
}

void offsetStatisticsAVX512(const UInt8 * symbols, size_t count, OffsetStatistics & result)
{
    const __m512i zero = _mm512_setzero_si512();
    const __m512i five_bits = _mm512_set1_epi8(0x1F);
    const __m512i largest = _mm512_set1_epi8(static_cast<char>(175));
    __m512i sum = zero;
    size_t without_bits = 0;
    __mmask64 bad = 0;
    forEachVectorAVX512(symbols, count, [&](__m512i v, __mmask64 in_data) ALWAYS_INLINE
    {
        /// The raw bits of a symbol are max(symbol >> 3, 1) - 1: the sum of symbol >> 3, less one for every symbol,
        /// plus one for every symbol below 8.
        const __m512i shifted = _mm512_and_si512(_mm512_srli_epi16(v, 3), five_bits);
        sum = _mm512_add_epi64(sum, _mm512_sad_epu8(shifted, zero));
        without_bits += countBits(_mm512_mask_testn_epi8_mask(in_data, shifted, shifted));
        /// Above 175, and zero.
        bad |= _mm512_cmpgt_epu8_mask(v, largest) | _mm512_mask_testn_epi8_mask(in_data, v, v);
    });
    /// Every symbol adds at least one to the sum or to the count, so this does not wrap around.
    result.raw_bits = sumOfLanesAVX512(sum) + without_bits - count;
    result.valid = bad == 0;
}

END_TARGET_SPECIFIC_CODE

#endif

TokenStatistics tokenStatistics(const UInt8 * tokens, size_t count)
{
    TokenStatistics result;
#if MINLZ_SIMD_AVX512
    if (isArchSupported(TargetArch::x86_64_icelake))
    {
        tokenStatisticsAVX512(tokens, count, result);
        return result;
    }
#endif
    size_t i = tokenStatisticsOfVectors(tokens, count, result);
    UInt64 bad = 0;
    for (; i + 8 <= count; i += 8)
    {
        const UInt64 x = load64(tokens + i);
        result.with_literals += countBits(x & (ONES << 1));
        result.repeats += countBits(x & ONES);
        /// The match length code 33 is the tokens 132 to 135: the bits 7 and 2.
        result.escapes += countBits(x & (x << 5) & HIGH_BITS);
        /// Above 135: the bit 7 and one of the bits 3 to 6.
        bad |= x & ((x & 0x7878787878787878ULL) + 0x7878787878787878ULL);
        UInt64 codes = (x >> 2) & 0x3F3F3F3F3F3F3F3FULL;
        codes = (codes & 0x00FF00FF00FF00FFULL) + ((codes >> 8) & 0x00FF00FF00FF00FFULL);
        result.match_codes += multiplyWithWraparound(codes, 0x0001000100010001ULL) >> 48;
    }
    for (; i < count; ++i)
    {
        const size_t token = tokens[i];
        result.match_codes += token >> 2;
        result.with_literals += (token >> 1) & 1;
        result.repeats += token & 1;
        result.escapes += (token >> 7) & (token >> 2) & 1;
        bad |= token & ((token & 0x78) + 0x78);
    }
    result.valid = result.valid && (bad & HIGH_BITS) == 0;
    return result;
}

/// The sum of the lengths is exact for any bytes: the escapes, which are any bytes, are summed with it.
LengthStatistics lengthStatistics(const UInt8 * lengths, size_t count)
{
    LengthStatistics result;
#if MINLZ_SIMD_AVX512
    if (isArchSupported(TargetArch::x86_64_icelake))
    {
        lengthStatisticsAVX512(lengths, count, result);
        return result;
    }
#endif
    size_t i = lengthStatisticsOfVectors(lengths, count, result);
    UInt64 bad = 0;
    for (; i + 8 <= count; i += 8)
    {
        const UInt64 x = load64(lengths + i);
        /// The bytes that are zero after the XOR with 33.
        const UInt64 z = x ^ 0x2121212121212121ULL;
        result.escapes += countBits(~(((z & LOW_BITS) + LOW_BITS) | z) & HIGH_BITS);
        /// Zero, 34 and above in the lower 7 bits, 128 and above.
        bad |= ~(((x & LOW_BITS) + LOW_BITS) | x) | ((x & LOW_BITS) + 0x5E5E5E5E5E5E5E5EULL) | x;
        const UInt64 pairs = (x & 0x00FF00FF00FF00FFULL) + ((x >> 8) & 0x00FF00FF00FF00FFULL);
        result.sum += multiplyWithWraparound(pairs, 0x0001000100010001ULL) >> 48;
    }
    for (; i < count; ++i)
    {
        const size_t length = lengths[i];
        result.sum += length;
        result.escapes += length == MAX_LENGTH + 1;
        if (length == 0 || length > MAX_LENGTH + 1)
            bad = HIGH_BITS;
    }
    result.valid = result.valid && (bad & HIGH_BITS) == 0;
    return result;
}

OffsetStatistics offsetStatistics(const UInt8 * symbols, size_t count)
{
    OffsetStatistics result;
#if MINLZ_SIMD_AVX512
    if (isArchSupported(TargetArch::x86_64_icelake))
    {
        offsetStatisticsAVX512(symbols, count, result);
        return result;
    }
#endif
    size_t i = offsetStatisticsOfVectors(symbols, count, result);
    UInt64 bad = 0;
    for (; i + 8 <= count; i += 8)
    {
        const UInt64 x = load64(symbols + i);
        /// Zero, and 176 and above.
        bad |= ~(((x & LOW_BITS) + LOW_BITS) | x) | (x & ((x & LOW_BITS) + 0x5050505050505050ULL));
        /// The raw bits of a symbol are max((symbol >> 3) - 1, 0): the sum of the bytes, less one for every byte
        /// that is not zero.
        const UInt64 y = (x >> 3) & 0x1F1F1F1F1F1F1F1FULL;
        result.raw_bits += multiplyWithWraparound(y, ONES) >> 56;
        result.raw_bits -= countBits((((y & LOW_BITS) + LOW_BITS) | y) & HIGH_BITS);
    }
    for (; i < count; ++i)
    {
        const size_t symbol = symbols[i];
        result.raw_bits += OFFSET_TABLE[symbol] >> 24;
        if (symbol == 0 || symbol > 175)
            bad = HIGH_BITS;
    }
    result.valid = result.valid && (bad & HIGH_BITS) == 0;
    return result;
}


/// The loops that run the operations.

/// The `count` (at most 20) raw bits at the bit position. Reads 8 bytes from the byte of the position.
ALWAYS_INLINE size_t rawBits(const UInt8 * raw, size_t bit_position, size_t count)
{
    return (load64(raw + (bit_position >> 3)) >> (bit_position & 7)) & ((size_t(1) << count) - 1);
}

/// Runs the operations from `from` to `to` of a chunk, from the positions `cursors` in its streams,
/// and reads and writes exactly the bytes of the operations: this is the loop for the end of the destination
/// and for the operations that the fast loops cannot run.
void executeExactly(
    UInt8 * dst, const UInt8 * literals, const Chunk & chunk, size_t from, size_t to, Cursors cursors, State & state)
{
    size_t position = state.output_position;
    size_t literal_position = state.literal_position;
    size_t last = state.repeat_offset;
    for (size_t i = from; i < to; ++i)
    {
        const size_t token = chunk.tokens[i];
        if (token & 2)
        {
            size_t length = chunk.literal_lengths[cursors.literal_lengths];
            ++cursors.literal_lengths;
            if (length > MAX_LENGTH)
            {
                length += chunk.escapes[cursors.escapes];
                ++cursors.escapes;
            }
            memcpy(dst + position, literals + literal_position, length);
            if (chunk.delta)
            {
                /// The references of the first 32 literals: the bytes before the operation at the previous offset,
                /// repeated when the offset is shorter. Without output there is nothing to add.
                const size_t distance = std::min(chunk.no_overlap ? std::max(last, MAX_LENGTH) : last, position);
                if (distance > 0)
                {
                    const UInt8 * const references = dst + position - distance;
                    const size_t end = std::min(length, MAX_LENGTH);
                    for (size_t j = 0, k = 0; j < end; ++j)
                    {
                        dst[position + j] = static_cast<UInt8>(dst[position + j] + references[k]);
                        ++k;
                        if (k == distance)
                            k = 0;
                    }
                }
            }
            position += length;
            literal_position += length;
        }
        if (!(token & 1))
        {
            const UInt32 entry = OFFSET_TABLE[chunk.offset_symbols[cursors.offset_symbols]];
            ++cursors.offset_symbols;
            const size_t bits = entry >> 24;
            last = (entry & 0xFFFFFF) + rawBits(chunk.raw, cursors.raw_bits, bits);
            cursors.raw_bits += bits;
        }
        size_t length = token >> 2;
        /// An offset that reaches before the output is clamped to the position.
        const size_t distance = std::min(chunk.no_overlap ? std::max(last, std::min(length, MAX_LENGTH)) : last, position);
        if (length > MAX_LENGTH)
        {
            length += chunk.escapes[cursors.escapes];
            ++cursors.escapes;
            if (distance < MAX_LENGTH)
                state.invalid = true;
        }
        if (distance >= length)
        {
            memcpy(dst + position, dst + position - distance, length);
        }
        else
        {
            for (size_t j = 0; j < length; ++j)
                dst[position + j] = dst[position - distance + j];
        }
        position += length;
    }
    state.output_position = position;
    state.literal_position = literal_position;
    state.repeat_offset = last;
}

/// 32 bytes that are loaded before they are stored: the source and the target of a copy may overlap.
struct Block
{
    UInt8 bytes[32];
};

ALWAYS_INLINE Block loadBlock(const UInt8 * p)
{
    Block block; // NOLINT(cppcoreguidelines-pro-type-member-init): the next line writes every byte
    memcpy(block.bytes, p, sizeof(block.bytes));
    return block;
}

ALWAYS_INLINE void storeBlock(UInt8 * p, const Block & block) { memcpy(p, block.bytes, sizeof(block.bytes)); }

/// The portable fast loop. It runs `to - from` operations from the positions `cursors` in the streams.
/// The operations must end at least `SLACK` bytes before the end of the destination, and with NO_OVERLAP
/// they must start at the position 32 or later (before it, an offset that is clamped to the position
/// can still be shorter than the match or than the 32 references of the literals).
///
/// The literal length and the offset symbol of every operation are read, and not used if the operation has none.
template <bool DELTA, bool NO_OVERLAP>
ALWAYS_INLINE void executeGeneric(
    UInt8 * dst, const UInt8 * literals, const Chunk & chunk, size_t from, size_t to, Cursors cursors, State & state)
{
    size_t position = state.output_position;
    size_t literal_position = state.literal_position;
    size_t last = state.repeat_offset;
    bool invalid = false;
    for (size_t i = from; i < to; ++i)
    {
        const size_t token = chunk.tokens[i];
        const bool has_literals = token & 2;
        const bool has_offset = !(token & 1);

        const size_t next_length = chunk.literal_lengths[cursors.literal_lengths];
        size_t literal_length = has_literals ? next_length : 0;
        cursors.literal_lengths += has_literals;

        const UInt32 entry = OFFSET_TABLE[chunk.offset_symbols[cursors.offset_symbols]];
        cursors.offset_symbols += has_offset;
        const size_t bits = entry >> 24;
        const size_t offset = (entry & 0xFFFFFF) + rawBits(chunk.raw, cursors.raw_bits, bits);
        cursors.raw_bits += has_offset ? bits : 0;

        /// The first 32 literals.
        Block block = loadBlock(literals + literal_position);
        if (DELTA)
        {
            if (NO_OVERLAP)
            {
                /// The position is at least 32, so the references are 32 bytes before the operation.
                const Block references = loadBlock(dst + position - std::min(std::max(last, MAX_LENGTH), position));
                for (size_t j = 0; j < 32; ++j)
                    block.bytes[j] = static_cast<UInt8>(block.bytes[j] + references.bytes[j]);
            }
            else
            {
                const size_t distance = std::min(last, position);
                if (distance >= 32)
                {
                    const Block references = loadBlock(dst + position - distance);
                    for (size_t j = 0; j < 32; ++j)
                        block.bytes[j] = static_cast<UInt8>(block.bytes[j] + references.bytes[j]);
                }
                else
                {
                    /// The distance is 0 only at the position 0, where the first byte of the destination is 0.
                    const UInt8 * const references = dst + position - distance;
                    const size_t period = std::max<size_t>(distance, 1);
                    for (size_t j = 0, k = 0; j < 32; ++j)
                    {
                        block.bytes[j] = static_cast<UInt8>(block.bytes[j] + references[k]);
                        ++k;
                        if (k == period)
                            k = 0;
                    }
                }
            }
        }
        storeBlock(dst + position, block);
        if (literal_length > MAX_LENGTH)
        {
            literal_length += chunk.escapes[cursors.escapes];
            ++cursors.escapes;
            for (size_t j = 32; j < literal_length; j += 32)
                storeBlock(dst + position + j, loadBlock(literals + literal_position + j));
        }
        position += literal_length;
        literal_position += literal_length;

        if (has_offset)
            last = offset;

        size_t length = token >> 2;
        if (NO_OVERLAP)
        {
            /// The raised offset is at least min(length, 32), and so is the position.
            const size_t distance = std::min(std::max(last, std::min(length, MAX_LENGTH)), position);
            if (length > MAX_LENGTH)
            {
                length += chunk.escapes[cursors.escapes];
                ++cursors.escapes;
            }
            for (size_t j = 0; j < std::max<size_t>(length, 1); j += 32)
                storeBlock(dst + position + j, loadBlock(dst + position - distance + j));
        }
        else
        {
            const size_t distance = std::min(last, position);
            if (length > MAX_LENGTH)
            {
                length += chunk.escapes[cursors.escapes];
                ++cursors.escapes;
                if (distance < MAX_LENGTH)
                    invalid = true;
            }
            if (distance < std::min(length, MAX_LENGTH))
            {
                for (size_t j = 0; j < length; ++j)
                    dst[position + j] = dst[position - distance + j];
            }
            else
            {
                for (size_t j = 0; j < std::max<size_t>(length, 1); j += 32)
                    storeBlock(dst + position + j, loadBlock(dst + position - distance + j));
            }
        }
        position += length;
    }
    state.output_position = position;
    state.literal_position = literal_position;
    state.repeat_offset = last;
    state.invalid = state.invalid || invalid;
}

#if MINLZ_SIMD_NEON || MINLZ_SIMD_AVX2

/// The tables of the fast loops with vectors.

/// `OFFSET_TABLE` for these loops: the number of the raw bits in the lowest byte, the mask of the raw bits in the bits
/// 8 to 31, the base of the offset in the upper 24 bits. The symbol 0, which an operation that repeats the offset
/// gets, is the offset 0 without raw bits, and the offset 0 means "keep the previous offset".
constexpr std::array<UInt64, 256> OFFSET_ENTRIES = []
{
    std::array<UInt64, 256> table{};
    for (size_t symbol = 1; symbol < 256; ++symbol)
    {
        const UInt64 base = OFFSET_TABLE[symbol] & 0xFFFFFF;
        const UInt64 bits = OFFSET_TABLE[symbol] >> 24;
        table[symbol] = bits | (((UInt64(1) << bits) - 1) << 8) | (base << 40);
    }
    return table;
}();

/// No symbol has more than 24 raw bits: the mask fits in its place.
static_assert(std::ranges::all_of(OFFSET_TABLE, [](UInt32 entry) { return (entry >> 24) <= 24; }));

#endif

#if MINLZ_SIMD_NEON || MINLZ_SIMD_AVX2 || MINLZ_SIMD_AVX512

/// The indexes that repeat the first bytes of 32 bytes: the row r has i % r in the byte i for r below 32,
/// and i for r from 32 (a match length code is at most 63). The row 0 is the row 1: the references of the literals
/// at the position 0 repeat the first byte of the destination, which is 0.
struct PatternIndexes
{
    alignas(64) UInt8 rows[64][32];
};

constexpr PatternIndexes PATTERN_INDEXES = []
{
    PatternIndexes result{};
    for (size_t row = 0; row < 64; ++row)
        for (size_t i = 0; i < 32; ++i)
            result.rows[row][i] = static_cast<UInt8>(row < 32 ? i % std::max<size_t>(row, 1) : i);
    return result;
}();

/// The indexes that continue a sequence with a period: the row r has i % r in the byte i, for r below 32.
/// 32 bytes from the byte m of the row r turn 32 bytes with the period r into the 32 bytes that follow their first m.
struct LongPatternIndexes
{
    alignas(64) UInt8 rows[32][64];
};

constexpr LongPatternIndexes LONG_PATTERN_INDEXES = []
{
    LongPatternIndexes result{};
    for (size_t row = 0; row < 32; ++row)
        for (size_t i = 0; i < 64; ++i)
            result.rows[row][i] = static_cast<UInt8>(i % std::max<size_t>(row, 1));
    return result;
}();

#endif


#if MINLZ_SIMD_NEON

/// The NEON fast loop, a port of the batched loops of `exec_neon.rs`. Literals and matches are copied 32 bytes
/// at a time as a pair of vectors. It takes the operations 8 at a time: the literal lengths and the offset symbols
/// of a batch are expanded to one byte per operation (zero for an operation without the value) with one table
/// lookup each, while the previous batch runs, so that an operation does not wait for the cursors of the previous one.

ALWAYS_INLINE uint8x16x2_t loadPair(const UInt8 * p)
{
    return uint8x16x2_t{{loadVector(p), loadVector(p + 16)}};
}

ALWAYS_INLINE void storePair(UInt8 * p, uint8x16x2_t pair)
{
    vst1q_u8(reinterpret_cast<uint8_t *>(p), pair.val[0]);
    vst1q_u8(reinterpret_cast<uint8_t *>(p + 16), pair.val[1]);
}

/// Repeats the first `period` bytes of the pair; `period` is below 64.
ALWAYS_INLINE uint8x16x2_t repeatFirstBytes(uint8x16x2_t pair, size_t period)
{
    const uint8x16x2_t indexes = loadPair(PATTERN_INDEXES.rows[period]);
    return uint8x16x2_t{{vqtbl2q_u8(pair, indexes.val[0]), vqtbl2q_u8(pair, indexes.val[1])}};
}

/// `flags` has 1 in the bytes of the operations of a batch that have a value in the stream at `values`.
/// Returns the values as one byte per operation, 0 for the operations without one, and moves `values` past them.
/// Reads 8 bytes at `values`.
ALWAYS_INLINE uint8x8_t expandValues(UInt64 flags, const UInt8 *& values)
{
    /// Byte i: the number of the values of the operations 0 to i.
    const UInt64 counts = multiplyWithWraparound(flags, ONES);
    /// The index of the value of every operation that has one, and an index out of range (which gives 0) for the others.
    const UInt64 indexes = (counts - flags) | ((flags ^ ONES) << 7);
    const uint8x16_t table = vcombine_u8(vld1_u8(reinterpret_cast<const uint8_t *>(values)), vdup_n_u8(0));
    values += counts >> 56;
    return vqtbl1_u8(table, vcreate_u8(indexes));
}

ALWAYS_INLINE UInt64 wordOf(uint8x8_t bytes) { return vget_lane_u64(vreinterpret_u64_u8(bytes), 0); }

/// Runs `count` operations whose tokens, literal lengths, offset symbols and escapes start at the pointers,
/// with the raw bits from `bit_position`. The requirements are those of `executeGeneric`.
template <bool DELTA, bool NO_OVERLAP>
ALWAYS_INLINE void executeNEON(
    UInt8 * const dst,
    const UInt8 * const literals,
    const UInt8 * tokens,
    const UInt8 * literal_lengths,
    const UInt8 * offset_symbols,
    const UInt8 * escapes,
    const UInt8 * const raw,
    size_t bit_position,
    size_t count,
    State & state)
{
    if (count == 0)
        return;

    UInt8 * out = dst + state.output_position;
    const UInt8 * literal = literals + state.literal_position;
    size_t last = state.repeat_offset;
    bool invalid = false;

    /// A match with an offset shorter than its length repeats the bytes before it, and the matches that follow it
    /// often continue the same sequence: runs of equal values are coded so, because a match of more than 32 bytes
    /// cannot have a short offset. Reading the source of every such match from the destination would wait for
    /// the bytes that the previous match has just stored. So the 32 bytes that such a match of a usual operation
    /// has stored are kept in `pattern`; they have the period `pattern_period`. A match without literals that starts
    /// at `pattern_end`, where the previous one ended after `pattern_shift` bytes, with the same offset, takes
    /// its bytes from there.
    uint8x16x2_t pattern{{vdupq_n_u8(0), vdupq_n_u8(0)}};
    const UInt8 * pattern_end = nullptr;
    size_t pattern_period = 0;
    size_t pattern_shift = 0;

    /// The address of a byte as a signed number: the address of the source of a match is compared with the address
    /// of `dst` so, because an offset can be larger than the address itself.
    auto addressOf = [](const UInt8 * p) ALWAYS_INLINE { return static_cast<Int64>(reinterpret_cast<uintptr_t>(p)); };
    const Int64 dst_address = addressOf(dst);

    /// An operation with the match length code, the literal length (0 without literals)
    /// and the offset symbol (0 for a repeat).
    auto run = [&](size_t match_code, size_t literal_length, size_t symbol) ALWAYS_INLINE
    {
        /// The first 32 literals. With DELTA they are added to their references: the 32 bytes at the previous offset
        /// before the operation, repeated when the offset is shorter. With NO_OVERLAP the offset is raised to 32,
        /// and it is at most the position, which is at least 32, so the references never repeat.
        uint8x16x2_t values = loadPair(literal);
        if (DELTA)
        {
            const size_t position = static_cast<size_t>(out - dst);
            uint8x16x2_t references;
            if (NO_OVERLAP)
            {
                references = loadPair(out - std::min(std::max<size_t>(last, 32), position));
            }
            else
            {
                const size_t distance = std::min(last, position);
                references = loadPair(out - distance);
                if (unlikely(distance < 32))
                    references = repeatFirstBytes(references, distance);
            }
            values.val[0] = vaddq_u8(values.val[0], references.val[0]);
            values.val[1] = vaddq_u8(values.val[1], references.val[1]);
        }
        storePair(out, values);

        /// The offset. Only the symbol 0 gives the offset 0.
        const UInt64 entry = OFFSET_ENTRIES[symbol];
        const UInt64 bits = load64(raw + (bit_position >> 3)) >> (bit_position & 7);
        const size_t offset = (static_cast<UInt32>(bits) & (static_cast<UInt32>(entry) >> 8)) + (entry >> 40);
        bit_position += entry & 0xFF;
        last = offset ? offset : last;

        /// The usual operation has at most 32 literals and a match of at most 32 bytes whose offset is not larger
        /// than the position: its literals are stored already, and its match is one store of 32 bytes.
        /// The conditions are tested together, before the positions move, and all the other operations share
        /// the code below: the usual one is shorter so than with a test where each case is handled.
        /// `match` is the end of the literals only if there are at most 32 of them, and it is in the destination
        /// anyway: an escape adds to the 33. With NO_OVERLAP an offset shorter than the match is not usual:
        /// it is raised below.
        UInt8 * const match = out + literal_length;
        if (likely(
                (literal_length <= MAX_LENGTH)
                & (addressOf(match) - static_cast<Int64>(last) >= dst_address)
                & (match_code <= MAX_LENGTH)
                & (!NO_OVERLAP | (last >= match_code))))
        {
            if (NO_OVERLAP || likely(last >= match_code))
            {
                storePair(match, loadPair(match - last));
            }
            else
            {
                /// The offset is below the length, which is at most 32: the match repeats the bytes before it.
                /// This is a branch of its own, apart from the test above, and the only one that an operation
                /// of such a run adds to the usual one: with more of them a block that is decoded for the first
                /// time loses more to the mispredicted branches than the pattern saves.
                if ((match == pattern_end) & (last == pattern_period))
                {
                    /// The match continues the sequence of the previous one (it has no literals: `pattern_end` is
                    /// never after `out`). Its bytes are the bytes of `pattern` from `pattern_shift`, with the same
                    /// period. The period is below 32 and the shift is at most 32: the indexes are inside the row.
                    const uint8x16x2_t indexes = loadPair(LONG_PATTERN_INDEXES.rows[last] + pattern_shift);
                    pattern = uint8x16x2_t{{vqtbl2q_u8(pattern, indexes.val[0]), vqtbl2q_u8(pattern, indexes.val[1])}};
                }
                else
                {
                    pattern = repeatFirstBytes(loadPair(match - last), last);
                    pattern_period = last;
                }
                storePair(match, pattern);
                pattern_end = match + match_code;
                pattern_shift = match_code;
            }
            out = match + match_code;
            literal += literal_length;
            return;
        }

        if (literal_length > MAX_LENGTH)
        {
            /// 33 and an escape: the first 32 literals are stored, the rest take (escape + 32) / 32 more pieces.
            const size_t escape = *escapes;
            ++escapes;
            literal_length = MAX_LENGTH + 1 + escape;
            const UInt8 * from = literal + 32;
            UInt8 * to = out + 32;
            for (size_t pieces = (escape + 32) >> 5; pieces != 0; --pieces)
            {
                storePair(to, loadPair(from));
                from += 32;
                to += 32;
            }
        }
        out += literal_length;
        literal += literal_length;

        /// The first 32 bytes of the match, from the offset clamped to the position.
        const size_t position = static_cast<size_t>(out - dst);
        const UInt8 * from = nullptr;
        if (NO_OVERLAP)
        {
            if (last < match_code)
                from = out - std::min(std::max(last, std::min<size_t>(match_code, 32)), position);
            else if (last > position)
                from = dst;
            else
                from = out - last;
            storePair(out, loadPair(from));
        }
        else if (last > position)
        {
            from = dst;
            const uint8x16x2_t pair = loadPair(from);
            storePair(out, position < match_code ? repeatFirstBytes(pair, position) : pair);
        }
        else
        {
            from = out - last;
            if (last < match_code)
                storePair(out, repeatFirstBytes(loadPair(from), last));
            else
                storePair(out, loadPair(from));
        }
        size_t match_length = match_code;
        if (match_code > MAX_LENGTH)
        {
            /// A match of 33 or more bytes must have an offset of at least 32. It is copied anyway.
            if (!NO_OVERLAP && static_cast<size_t>(out - from) < 32)
                invalid = true;
            const size_t escape = *escapes;
            ++escapes;
            match_length = MAX_LENGTH + 1 + escape;
            const UInt8 * source = from + 32;
            UInt8 * to = out + 32;
            for (size_t pieces = (escape + 32) >> 5; pieces != 0; --pieces)
            {
                storePair(to, loadPair(source));
                source += 32;
                to += 32;
            }
        }
        out += match_length;
    };

    auto expand = [&](uint8x8_t & lengths, uint8x8_t & symbols) ALWAYS_INLINE
    {
        const UInt64 token_word = load64(tokens);
        lengths = expandValues((token_word >> 1) & ONES, literal_lengths);
        symbols = expandValues(~token_word & ONES, offset_symbols);
    };

    uint8x8_t next_lengths;
    uint8x8_t next_symbols;
    expand(next_lengths, next_symbols);
    while (count >= 8)
    {
        const UInt64 token_word = load64(tokens);
        tokens += 8;
        const UInt64 length_word = wordOf(next_lengths);
        const UInt64 symbol_word = wordOf(next_symbols);
        count -= 8;
        /// The values of a batch that is not whole are expanded with the tokens after the last one:
        /// what they give is not used.
        if (count != 0)
            expand(next_lengths, next_symbols);
        run((token_word >> 2) & 0x3F, length_word & 0xFF, symbol_word & 0xFF);
        run((token_word >> 10) & 0x3F, (length_word >> 8) & 0xFF, (symbol_word >> 8) & 0xFF);
        run((token_word >> 18) & 0x3F, (length_word >> 16) & 0xFF, (symbol_word >> 16) & 0xFF);
        run((token_word >> 26) & 0x3F, (length_word >> 24) & 0xFF, (symbol_word >> 24) & 0xFF);
        run((token_word >> 34) & 0x3F, (length_word >> 32) & 0xFF, (symbol_word >> 32) & 0xFF);
        run((token_word >> 42) & 0x3F, (length_word >> 40) & 0xFF, (symbol_word >> 40) & 0xFF);
        run((token_word >> 50) & 0x3F, (length_word >> 48) & 0xFF, (symbol_word >> 48) & 0xFF);
        run(token_word >> 58, length_word >> 56, symbol_word >> 56);
    }
    if (count != 0)
    {
        UInt64 token_word = load64(tokens);
        UInt64 length_word = wordOf(next_lengths);
        UInt64 symbol_word = wordOf(next_symbols);
        do
        {
            run((token_word >> 2) & 0x3F, length_word & 0xFF, symbol_word & 0xFF);
            token_word >>= 8;
            length_word >>= 8;
            symbol_word >>= 8;
            --count;
        } while (count != 0);
    }

    state.output_position = static_cast<size_t>(out - dst);
    state.literal_position = static_cast<size_t>(literal - literals);
    state.repeat_offset = last;
    state.invalid = state.invalid || invalid;
}

#endif


#if MINLZ_SIMD_AVX2

/// The fast loop for x86-64 with AVX2. It is the NEON loop above, operation for operation, with one vector
/// of 32 bytes in place of a pair of vectors: the same batches of 8 operations, the same test of the usual operation,
/// the same bytes of the buffers read and written. Why the loop is so is told there; here only what x86-64
/// does otherwise is told. (The AVX2 loop of the reference, `exec_avx2.rs`, takes one operation at a time.)
/// The instructions `pdep` and `pext` are not used: they are slow on AMD Zen 1 and Zen 2.

/// The 16 bytes at `p` in both halves of a vector.
ALWAYS_INLINE __m256i loadIntoBothHalves(const UInt8 * p)
{
    return _mm256_broadcastsi128_si256(_mm_loadu_si128(reinterpret_cast<const __m128i_u *>(p)));
}

/// A lookup in a table of 32 bytes with indexes below 32, which AVX2 does not have: its lookup (`pshufb`) takes
/// a byte of the same half of the vector by the lower 4 bits of the index, and gives zero if the index has the top bit.
/// So this is two lookups: one in `table`, and one in `other_halves`, which has the upper half of the table
/// in its lower half and the lower half of the table in its upper half. What is added to the indexes of each
/// lookup gives the top bit to those that point into the half that this lookup does not have.
ALWAYS_INLINE __m256i lookup32(__m256i table, __m256i other_halves, __m256i indexes)
{
    const Int64 below_16 = 0x7070707070707070LL;
    const Int64 from_16 = static_cast<Int64>(0xF0F0F0F0F0F0F0F0ULL);
    const __m256i in_table = _mm256_add_epi8(indexes, _mm256_setr_epi64x(below_16, below_16, from_16, from_16));
    const __m256i in_other_halves = _mm256_add_epi8(indexes, _mm256_setr_epi64x(from_16, from_16, below_16, below_16));
    return _mm256_or_si256(_mm256_shuffle_epi8(table, in_table), _mm256_shuffle_epi8(other_halves, in_other_halves));
}

/// The 32 bytes at `from` with their first `period` bytes repeated; `period` is below 64.
/// Reads the 32 bytes. The lower half of the result takes only bytes of its own half, so the lower half
/// of the bytes, loaded once more into both halves, is all that the second lookup needs.
ALWAYS_INLINE __m256i repeatFirstBytes(const UInt8 * from, size_t period)
{
    return lookup32(load256(from), loadIntoBothHalves(from), load256(PATTERN_INDEXES.rows[period]));
}

/// The 32 bytes that follow the first `shift` (at most 32) bytes of `pattern`, which has the period `period`
/// (below 32). With a period of at most 16 each half of the pattern holds whole periods and continues itself,
/// with the same indexes: this is one lookup, and the usual case (runs of equal values of 1, 2, 4 or 8 bytes).
ALWAYS_INLINE __m256i continuePattern(__m256i pattern, size_t period, size_t shift)
{
    const UInt8 * const indexes = LONG_PATTERN_INDEXES.rows[period] + shift;
    if (likely(period <= 16))
        return _mm256_shuffle_epi8(pattern, loadIntoBothHalves(indexes));
    return lookup32(pattern, _mm256_permute4x64_epi64(pattern, 0x4E), load256(indexes));
}

/// `flags` has 1 in the bytes of the operations of a batch that have a value in the stream at `values`.
/// Returns the values as one byte per operation, 0 for the operations without one, and moves `values` past them.
/// Reads 8 bytes at `values`.
ALWAYS_INLINE UInt64 expandValues(UInt64 flags, const UInt8 *& values)
{
    /// Byte i: the number of the values of the operations 0 to i.
    const UInt64 counts = multiplyWithWraparound(flags, ONES);
    /// The index of the value of every operation that has one, and an index with the top bit (which gives 0)
    /// for the others.
    const UInt64 indexes = (counts - flags) | ((flags ^ ONES) << 7);
    const __m128i table = _mm_loadl_epi64(reinterpret_cast<const __m128i_u *>(values));
    values += counts >> 56;
    return static_cast<UInt64>(_mm_cvtsi128_si64(_mm_shuffle_epi8(table, _mm_cvtsi64_si128(static_cast<Int64>(indexes)))));
}

/// Runs `count` operations whose tokens, literal lengths, offset symbols and escapes start at the pointers,
/// with the raw bits from `bit_position`. The requirements are those of `executeGeneric`.
template <bool DELTA, bool NO_OVERLAP>
ALWAYS_INLINE void executeAVX2(
    UInt8 * const dst,
    const UInt8 * const literals,
    const UInt8 * tokens,
    const UInt8 * literal_lengths,
    const UInt8 * offset_symbols,
    const UInt8 * escapes,
    const UInt8 * const raw,
    size_t bit_position,
    size_t count,
    State & state)
{
    if (count == 0)
        return;

    UInt8 * out = dst + state.output_position;
    const UInt8 * literal = literals + state.literal_position;
    size_t last = state.repeat_offset;
    bool invalid = false;

    /// The 32 bytes that the last match with an offset shorter than its length has stored, see `executeNEON`.
    __m256i pattern = _mm256_setzero_si256();
    const UInt8 * pattern_end = nullptr;
    size_t pattern_period = 0;
    size_t pattern_shift = 0;

    /// The address of a byte as a signed number: the address of the source of a match is compared with the address
    /// of `dst` so, because an offset can be larger than the address itself.
    auto addressOf = [](const UInt8 * p) ALWAYS_INLINE { return static_cast<Int64>(reinterpret_cast<uintptr_t>(p)); };
    const Int64 dst_address = addressOf(dst);

    /// An operation with the match length code, the literal length (0 without literals)
    /// and the offset symbol (0 for a repeat).
    auto run = [&](size_t match_code, size_t literal_length, size_t symbol) ALWAYS_INLINE
    {
        /// The first 32 literals. With DELTA they are added to their references: the 32 bytes at the previous offset
        /// before the operation, repeated when the offset is shorter. With NO_OVERLAP the offset is raised to 32,
        /// and it is at most the position, which is at least 32, so the references never repeat.
        __m256i values = load256(literal);
        if (DELTA)
        {
            const size_t position = static_cast<size_t>(out - dst);
            if (NO_OVERLAP)
            {
                values = _mm256_add_epi8(values, load256(out - std::min(std::max<size_t>(last, 32), position)));
            }
            else
            {
                const size_t distance = std::min(last, position);
                const UInt8 * const references = out - distance;
                values = _mm256_add_epi8(
                    values, likely(distance >= 32) ? load256(references) : repeatFirstBytes(references, distance));
            }
        }
        store256(out, values);

        /// The offset. Only the symbol 0 gives the offset 0.
        const UInt64 entry = OFFSET_ENTRIES[symbol];
        const UInt64 bits = load64(raw + (bit_position >> 3)) >> (bit_position & 7);
        const size_t offset = (static_cast<UInt32>(bits) & (static_cast<UInt32>(entry) >> 8)) + (entry >> 40);
        bit_position += entry & 0xFF;
        last = offset ? offset : last;

        /// The usual operation: at most 32 literals and a match of at most 32 bytes whose offset is not larger
        /// than the position. Its literals are stored already, and its match is one store of 32 bytes.
        /// `match` is in the destination whatever the literal length is: an escape adds to the 33.
        UInt8 * const match = out + literal_length;
        if (likely(
                (literal_length <= MAX_LENGTH)
                & (addressOf(match) - static_cast<Int64>(last) >= dst_address)
                & (match_code <= MAX_LENGTH)
                & (!NO_OVERLAP | (last >= match_code))))
        {
            if (NO_OVERLAP || likely(last >= match_code))
            {
                store256(match, load256(match - last));
            }
            else
            {
                /// The offset is below the length, which is at most 32: the match repeats the bytes before it.
                if ((match == pattern_end) & (last == pattern_period))
                {
                    /// The match continues the sequence of the previous one: its bytes are the bytes of `pattern`
                    /// from `pattern_shift`. The period is below 32 and the shift is at most 32.
                    pattern = continuePattern(pattern, last, pattern_shift);
                }
                else
                {
                    pattern = repeatFirstBytes(match - last, last);
                    pattern_period = last;
                }
                store256(match, pattern);
                pattern_end = match + match_code;
                pattern_shift = match_code;
            }
            out = match + match_code;
            literal += literal_length;
            return;
        }

        if (literal_length > MAX_LENGTH)
        {
            /// 33 and an escape: the first 32 literals are stored, the rest take (escape + 32) / 32 more pieces.
            const size_t escape = *escapes;
            ++escapes;
            literal_length = MAX_LENGTH + 1 + escape;
            const UInt8 * from = literal + 32;
            UInt8 * to = out + 32;
            for (size_t pieces = (escape + 32) >> 5; pieces != 0; --pieces)
            {
                store256(to, load256(from));
                from += 32;
                to += 32;
            }
        }
        out += literal_length;
        literal += literal_length;

        /// The first 32 bytes of the match, from the offset clamped to the position.
        const size_t position = static_cast<size_t>(out - dst);
        const UInt8 * from = nullptr;
        if (NO_OVERLAP)
        {
            if (last < match_code)
                from = out - std::min(std::max(last, std::min<size_t>(match_code, 32)), position);
            else if (last > position)
                from = dst;
            else
                from = out - last;
            store256(out, load256(from));
        }
        else if (last > position)
        {
            from = dst;
            store256(out, position < match_code ? repeatFirstBytes(from, position) : load256(from));
        }
        else
        {
            from = out - last;
            store256(out, last < match_code ? repeatFirstBytes(from, last) : load256(from));
        }
        size_t match_length = match_code;
        if (match_code > MAX_LENGTH)
        {
            /// A match of 33 or more bytes must have an offset of at least 32. It is copied anyway.
            if (!NO_OVERLAP && static_cast<size_t>(out - from) < 32)
                invalid = true;
            const size_t escape = *escapes;
            ++escapes;
            match_length = MAX_LENGTH + 1 + escape;
            const UInt8 * source = from + 32;
            UInt8 * to = out + 32;
            for (size_t pieces = (escape + 32) >> 5; pieces != 0; --pieces)
            {
                store256(to, load256(source));
                source += 32;
                to += 32;
            }
        }
        out += match_length;
    };

    /// The literal lengths and the offset symbols of the 8 operations at `tokens`, one byte per operation.
    auto expand = [&](UInt64 & lengths, UInt64 & symbols) ALWAYS_INLINE
    {
        const UInt64 token_word = load64(tokens);
        lengths = expandValues((token_word >> 1) & ONES, literal_lengths);
        symbols = expandValues(~token_word & ONES, offset_symbols);
    };

    UInt64 next_lengths = 0;
    UInt64 next_symbols = 0;
    expand(next_lengths, next_symbols);
    while (count >= 8)
    {
        const UInt64 token_word = load64(tokens);
        tokens += 8;
        const UInt64 length_word = next_lengths;
        const UInt64 symbol_word = next_symbols;
        count -= 8;
        /// The values of a batch that is not whole are expanded with the tokens after the last one:
        /// what they give is not used.
        if (count != 0)
            expand(next_lengths, next_symbols);
        run((token_word >> 2) & 0x3F, length_word & 0xFF, symbol_word & 0xFF);
        run((token_word >> 10) & 0x3F, (length_word >> 8) & 0xFF, (symbol_word >> 8) & 0xFF);
        run((token_word >> 18) & 0x3F, (length_word >> 16) & 0xFF, (symbol_word >> 16) & 0xFF);
        run((token_word >> 26) & 0x3F, (length_word >> 24) & 0xFF, (symbol_word >> 24) & 0xFF);
        run((token_word >> 34) & 0x3F, (length_word >> 32) & 0xFF, (symbol_word >> 32) & 0xFF);
        run((token_word >> 42) & 0x3F, (length_word >> 40) & 0xFF, (symbol_word >> 40) & 0xFF);
        run((token_word >> 50) & 0x3F, (length_word >> 48) & 0xFF, (symbol_word >> 48) & 0xFF);
        run(token_word >> 58, length_word >> 56, symbol_word >> 56);
    }
    if (count != 0)
    {
        UInt64 token_word = load64(tokens);
        UInt64 length_word = next_lengths;
        UInt64 symbol_word = next_symbols;
        do
        {
            run((token_word >> 2) & 0x3F, length_word & 0xFF, symbol_word & 0xFF);
            token_word >>= 8;
            length_word >>= 8;
            symbol_word >>= 8;
            --count;
        } while (count != 0);
    }

    state.output_position = static_cast<size_t>(out - dst);
    state.literal_position = static_cast<size_t>(literal - literals);
    state.repeat_offset = last;
    state.invalid = state.invalid || invalid;
}

#endif


#if MINLZ_SIMD_AVX512

BEGIN_X86_64_ICELAKE_SPECIFIC_CODE

/// The fast loop for x86-64 with AVX-512, a port of `exec` of `exec_avx512.rs`. It takes the operations 64 at a time.
/// For every batch, vectors find the literal length of every operation (zero without literals) and its offset
/// (the previous offset for an operation that repeats it), so the loop that copies has nothing to find in the streams
/// but the escapes, and an operation does not wait for the offset of the previous one.
/// Then every operation runs as in the NEON loop, with one vector of 32 bytes as in the AVX2 loop: the same test
/// of the usual operation and the same matches that continue a run with a short period (`executeNEON` tells why).
/// The loop of the reference tests every rare case of an operation apart.
///
/// What it reads of the streams is exact, so it needs less than `executeGeneric` allows: the tokens of the batch
/// and the bytes of the raw bits are loaded with a mask, the literal lengths and the offset symbols are loaded
/// by `vpexpandb`, which reads as many bytes as its mask has bits, and none of these loads touches the memory
/// of the bytes that it leaves out. Only the escapes are read one by one.
///
/// The literals and the destination are read and written as by the other loops. Whatever its lengths are,
/// an operation loads 32 bytes at its first literal, at the references of its literals and at the source of its match,
/// and stores 32 bytes at the output position and at the start of its match; a run of literals or a match of more
/// than 32 bytes goes on in pieces of 32 bytes. So an operation reads up to `SLACK` bytes after the literals
/// that it takes, and reads and writes up to `SLACK` bytes after its end in the destination.

/// No symbol has more than 24 raw bits. The loop relies on that in three places: the bits of 8 operations
/// are summed in a byte, the bits of an offset are taken from the 4 bytes at the byte of its bit position,
/// and the bits of 16 operations start inside 64 bytes: (7 + 15 * 24) / 8 + 3 is below 64.
static_assert(std::ranges::all_of(OFFSET_TABLE, [](UInt32 entry) { return (entry >> 24) <= 24; }));

/// The loop finds the offset of a symbol without the table: the number of the raw bits of a valid symbol
/// is max(symbol >> 3, 1) - 1, and its base is ((symbol & 7) | (min(symbol, 8) & 8)) shifted left by that number.
/// `offsetStatisticsAVX512` counts the raw bits in the same way.
static_assert([]
{
    for (UInt32 symbol = 1; symbol <= 175; ++symbol)
    {
        const UInt32 bits = std::max<UInt32>(symbol >> 3, 1) - 1;
        if (OFFSET_TABLE[symbol] != ((((symbol & 7) | (std::min<UInt32>(symbol, 8) & 8)) << bits) | (bits << 24)))
            return false;
    }
    return true;
}());

ALWAYS_INLINE __m256i load32AVX512(const UInt8 * p) { return _mm256_loadu_si256(reinterpret_cast<const __m256i_u *>(p)); }
ALWAYS_INLINE void store32AVX512(UInt8 * p, __m256i v) { _mm256_storeu_si256(reinterpret_cast<__m256i_u *>(p), v); }

/// The 32 bytes at `from` with their first `period` bytes repeated; `period` is below 64. Reads the 32 bytes.
/// The bytes after the first `period` ones may be bytes of the destination that are not written yet. The result
/// does not have them, but MemorySanitizer does not follow which bytes `vpermb` takes: for it, a byte of the result
/// is uninitialized if the byte of the same lane was. So under it only the bytes that the result has are loaded
/// (with a period of zero, which no valid block has, the result is the first byte).
ALWAYS_INLINE __m256i repeatFirstBytesAVX512(const UInt8 * from, size_t period)
{
#if defined(MEMORY_SANITIZER)
    const __mmask32 in_period = _bzhi_u32(~UInt32(0), static_cast<UInt32>(std::clamp<size_t>(period, 1, 32)));
    const __m256i bytes = _mm256_maskz_loadu_epi8(in_period, from);
#else
    const __m256i bytes = load32AVX512(from);
#endif
    return _mm256_permutexvar_epi8(load32AVX512(PATTERN_INDEXES.rows[period]), bytes);
}

/// A vector of zeros that the compiler does not know to be zeros. `vpexpandb` merges the values that it loads
/// into it. If the compiler knew the zeros, it would take the form of `vpexpandb` that zeroes the other bytes,
/// and AMD Zen 4 and Zen 5 make that form wait for the previous value of its register, which the compiler
/// chooses freely: in the reference it was the register of the last copy of the previous batch.
ALWAYS_INLINE __m512i opaqueZeroAVX512()
{
    __m512i zero = _mm512_setzero_si512();
    __asm__("" : "+v"(zero));
    return zero;
}

/// The literal lengths and the offsets of a batch of operations.
struct BatchAVX512
{
    alignas(64) UInt8 literal_lengths[64];
    alignas(64) UInt32 offsets[64];
};

/// Runs the operations `from` to `to` of a chunk from the positions `cursors` in its streams.
/// The requirements for the destination and the literals are those of `executeGeneric`. The streams must be
/// what `runOperations` has checked: the tokens say how many values the other streams have, every offset symbol
/// is from 1 to 175, and `chunk.num_raw_bits` is the number of the raw bits of all the offset symbols.
template <bool DELTA, bool NO_OVERLAP>
void executeAVX512(
    UInt8 * const dst,
    const UInt8 * const literals,
    const Chunk & chunk,
    size_t from,
    size_t to,
    const Cursors & cursors,
    State & state)
{
    if (from == to)
        return;

    const UInt8 * tokens = chunk.tokens + from;
    const UInt8 * const tokens_end = chunk.tokens + to;
    const UInt8 * literal_lengths = chunk.literal_lengths + cursors.literal_lengths;
    const UInt8 * offset_symbols = chunk.offset_symbols + cursors.offset_symbols;
    const UInt8 * escapes = chunk.escapes + cursors.escapes;
    const UInt8 * const raw = chunk.raw;
    /// The bytes of the raw bits of the chunk.
    const size_t raw_size = (chunk.num_raw_bits + 7) >> 3;
    size_t bit_position = cursors.raw_bits;

    UInt8 * out = dst + state.output_position;
    const UInt8 * literal = literals + state.literal_position;
    /// The offset of the previous operation, for the references of the literals: only with DELTA.
    size_t last = state.repeat_offset;
    bool invalid = false;

    /// The 32 bytes that the last match with an offset shorter than its length has stored, see `executeNEON`.
    __m256i pattern = _mm256_setzero_si256();
    const UInt8 * pattern_end = nullptr;
    size_t pattern_period = 0;
    size_t pattern_shift = 0;

    /// The address of a byte as a signed number: the address of the source of a match is compared with the address
    /// of `dst` so, because an offset can be larger than the address itself.
    auto addressOf = [](const UInt8 * p) ALWAYS_INLINE { return static_cast<Int64>(reinterpret_cast<uintptr_t>(p)); };
    const Int64 dst_address = addressOf(dst);

    const __m512i zero = _mm512_setzero_si512();
    const __m512i all_ones = _mm512_set1_epi32(-1);
    const __m512i ones_in_bytes = _mm512_set1_epi8(1);
    const __m512i twos_in_bytes = _mm512_set1_epi8(2);
    const __m512i five_bits_in_bytes = _mm512_set1_epi8(0x1F);
    const __m512i seven = _mm512_set1_epi32(7);
    const __m512i eight = _mm512_set1_epi32(8);
    const __m512i fifteen = _mm512_set1_epi32(15);
    const __m512i thirty_two = _mm512_set1_epi32(static_cast<int>(MAX_LENGTH));
    const __m512i lane_numbers = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
    /// The lanes 0 to 7 take the lane 0 of 32 bits (the lower half of the first lane of 64 bits),
    /// the lanes 8 to 15 take the lane 2 (the lower half of the second one).
    const __m512i halves_of_group = _mm512_setr_epi32(0, 0, 0, 0, 0, 0, 0, 0, 2, 2, 2, 2, 2, 2, 2, 2);
    /// Puts the lowest byte of every lane of 32 bits into all its bytes.
    const __m512i lowest_bytes = _mm512_broadcast_i32x4(_mm_setr_epi8(0, 0, 0, 0, 4, 4, 4, 4, 8, 8, 8, 8, 12, 12, 12, 12));
    const __m512i byte_numbers = _mm512_set1_epi32(0x03020100);

    /// The offset after the last operation of the previous batch, in every lane.
    __m512i carry = _mm512_set1_epi32(static_cast<int>(state.repeat_offset));
    BatchAVX512 batch; // NOLINT(cppcoreguidelines-pro-type-member-init): every element is stored before it is read

    do
    {
        const size_t count = std::min<size_t>(static_cast<size_t>(tokens_end - tokens), 64);
        const __mmask64 in_batch = _bzhi_u64(~UInt64(0), static_cast<UInt32>(count));
        /// Only the tokens of the batch are read: the other bytes of the vector are zero, and such a token
        /// is an operation without literals and with a new offset, so its bit is taken out of the second mask.
        __m512i token_vector = _mm512_maskz_loadu_epi8(in_batch, tokens);
        const __mmask64 with_literals = _mm512_test_epi8_mask(token_vector, twos_in_bytes);
        __mmask64 with_offset = _mm512_mask_testn_epi8_mask(in_batch, token_vector, ones_in_bytes);

        /// The literal length and the offset symbol of every operation, zero for an operation without one.
        /// As many bytes of each stream are read as the batch has values in it.
        _mm512_store_si512(
            batch.literal_lengths, _mm512_mask_expandloadu_epi8(opaqueZeroAVX512(), with_literals, literal_lengths));
        literal_lengths += countBits(with_literals);
        __m512i symbols = _mm512_mask_expandloadu_epi8(opaqueZeroAVX512(), with_offset, offset_symbols);
        offset_symbols += countBits(with_offset);

        /// The number of the raw bits of every operation: max(symbol >> 3, 1) - 1, and zero for the symbol 0.
        /// Then the bits before every operation within its 8 operations (the sums of 8 counts fit into a byte),
        /// the bits of every 8 operations, and the bit position where every 8 operations start.
        __m512i bit_counts
            = _mm512_subs_epu8(_mm512_and_si512(_mm512_srli_epi16(symbols, 3), five_bits_in_bytes), ones_in_bytes);
        __m512i bits_before = bit_counts;
        bits_before = _mm512_add_epi8(bits_before, _mm512_slli_epi64(bits_before, 8));
        bits_before = _mm512_add_epi8(bits_before, _mm512_slli_epi64(bits_before, 16));
        bits_before = _mm512_add_epi8(bits_before, _mm512_slli_epi64(bits_before, 32));
        bits_before = _mm512_sub_epi8(bits_before, bit_counts);
        const __m512i bits_of_eight = _mm512_sad_epu8(bit_counts, zero);
        __m512i bits_up_to_eight = bits_of_eight;
        bits_up_to_eight = _mm512_add_epi64(bits_up_to_eight, _mm512_alignr_epi64(bits_up_to_eight, zero, 7));
        bits_up_to_eight = _mm512_add_epi64(bits_up_to_eight, _mm512_alignr_epi64(bits_up_to_eight, zero, 6));
        bits_up_to_eight = _mm512_add_epi64(bits_up_to_eight, _mm512_alignr_epi64(bits_up_to_eight, zero, 4));
        __m512i positions_of_eight = _mm512_add_epi64(
            _mm512_sub_epi64(bits_up_to_eight, bits_of_eight), _mm512_set1_epi64(static_cast<Int64>(bit_position)));
        /// The last lane has the bits of the whole batch.
        bit_position += static_cast<size_t>(
            _mm_cvtsi128_si64(_mm512_castsi512_si128(_mm512_alignr_epi64(bits_up_to_eight, bits_up_to_eight, 7))));

        /// The offsets, 16 operations at a time: these are the lowest 16 bytes or 2 lanes of 64 bits of the vectors
        /// above, which then move down by as much.
        for (size_t group = 0; group < count; group += 16)
        {
            /// For every operation, the lane of the last new offset up to it, or -1 if the group has none up to it:
            /// such an operation has the offset that the operations before the group have left.
            __m512i source = _mm512_mask_mov_epi32(all_ones, static_cast<__mmask16>(with_offset), lane_numbers);
            source = _mm512_max_epi32(_mm512_alignr_epi32(source, all_ones, 15), source);
            source = _mm512_max_epi32(_mm512_alignr_epi32(source, all_ones, 14), source);
            source = _mm512_max_epi32(_mm512_alignr_epi32(source, all_ones, 12), source);
            source = _mm512_max_epi32(_mm512_alignr_epi32(source, all_ones, 8), source);

            const __m512i symbol = _mm512_cvtepu8_epi32(_mm512_castsi512_si128(symbols));
            const __m512i bits = _mm512_cvtepu8_epi32(_mm512_castsi512_si128(bit_counts));
            /// The bit position of every operation.
            const __m512i position = _mm512_add_epi32(
                _mm512_permutexvar_epi32(halves_of_group, positions_of_eight),
                _mm512_cvtepu8_epi32(_mm512_castsi512_si128(bits_before)));

            /// The bytes of the raw bits from the byte of the first bit position of the group: up to 64,
            /// and no byte after the bytes of the raw bits of the chunk is read (such bytes are zero in the vector,
            /// and are never inside the bits of an offset). A bit position is at most `chunk.num_raw_bits`,
            /// so its byte is at most `raw_size`.
            const size_t first_byte = static_cast<size_t>(_mm_cvtsi128_si64(_mm512_castsi512_si128(positions_of_eight))) >> 3;
            const __mmask64 in_raw = _bzhi_u64(~UInt64(0), static_cast<UInt32>(std::min<size_t>(raw_size - first_byte, 64)));
            const __m512i window = _mm512_maskz_loadu_epi8(in_raw, raw + first_byte);
            /// The 4 bytes from the byte of every bit position: the bits of 16 operations start in the first
            /// 39 bytes of the 64. Then the bits themselves.
            __m512i index = _mm512_sub_epi32(position, _mm512_set1_epi32(static_cast<int>(first_byte << 3)));
            index = _mm512_shuffle_epi8(_mm512_srli_epi32(index, 3), lowest_bytes);
            index = _mm512_add_epi8(index, byte_numbers);
            __m512i value = _mm512_permutexvar_epi8(index, window);
            value = _mm512_srlv_epi32(value, _mm512_and_si512(position, seven));
            value = _mm512_andnot_si512(_mm512_sllv_epi32(all_ones, bits), value);
            /// The offset is its base, ((symbol & 7) | (min(symbol, 8) & 8)) << bits, plus the raw bits.
            /// The symbol 0 gives 0, and this lane is not taken below.
            const __m512i base = _mm512_ternarylogic_epi32(_mm512_min_epu32(eight, symbol), symbol, seven, 0xD8);
            value = _mm512_add_epi32(_mm512_sllv_epi32(base, bits), value);
            /// An index of -1 takes the last lane of `carry`.
            const __m512i offsets = _mm512_permutex2var_epi32(value, source, carry);
            carry = _mm512_permutexvar_epi32(fifteen, offsets);

            if (NO_OVERLAP && !DELTA)
            {
                /// The offsets are raised here to min(match length code, 32). With DELTA the references
                /// of the literals need the offsets as they are, and the loop below raises them.
                /// What the next operations repeat is the offset that is not raised.
                const __m512i codes = _mm512_srli_epi32(_mm512_cvtepu8_epi32(_mm512_castsi512_si128(token_vector)), 2);
                _mm512_store_si512(batch.offsets + group, _mm512_max_epu32(offsets, _mm512_min_epu32(codes, thirty_two)));
                token_vector = _mm512_alignr_epi32(zero, token_vector, 4);
            }
            else
            {
                _mm512_store_si512(batch.offsets + group, offsets);
            }

            with_offset >>= 16;
            symbols = _mm512_alignr_epi32(zero, symbols, 4);
            bit_counts = _mm512_alignr_epi32(zero, bit_counts, 4);
            bits_before = _mm512_alignr_epi32(zero, bits_before, 4);
            positions_of_eight = _mm512_alignr_epi64(zero, positions_of_eight, 2);
        }

        for (size_t i = 0; i < count; ++i)
        {
            const size_t match_code = tokens[i] >> 2;
            size_t literal_length = batch.literal_lengths[i];
            const size_t offset = batch.offsets[i];

            /// The first 32 literals. With DELTA they are added to their references: the 32 bytes at the previous offset
            /// before the operation, repeated when the offset is shorter. With NO_OVERLAP the offset is raised to 32,
            /// and it is at most the position, which is at least 32, so the references never repeat.
            __m256i values = load32AVX512(literal);
            if (DELTA)
            {
                const size_t position = static_cast<size_t>(out - dst);
                if (NO_OVERLAP)
                {
                    values = _mm256_add_epi8(values, load32AVX512(out - std::min(std::max<size_t>(last, 32), position)));
                }
                else
                {
                    const size_t distance = std::min(last, position);
                    const UInt8 * const references = out - distance;
                    values = _mm256_add_epi8(
                        values, likely(distance >= 32) ? load32AVX512(references) : repeatFirstBytesAVX512(references, distance));
                }
                last = offset;
            }
            store32AVX512(out, values);

            /// The usual operation: at most 32 literals and a match of at most 32 bytes whose offset is not larger
            /// than the position. Its literals are stored already, and its match is one store of 32 bytes.
            /// `match` is in the destination whatever the literal length is: an escape adds to the 33.
            /// With NO_OVERLAP an offset shorter than the match is not usual; without DELTA there is none,
            /// because the offsets of the batch are raised.
            UInt8 * const match = out + literal_length;
            if (likely(
                    (literal_length <= MAX_LENGTH)
                    & (addressOf(match) - static_cast<Int64>(offset) >= dst_address)
                    & (match_code <= MAX_LENGTH)
                    & (!(NO_OVERLAP && DELTA) | (offset >= match_code))))
            {
                if (NO_OVERLAP || likely(offset >= match_code))
                {
                    store32AVX512(match, load32AVX512(match - offset));
                }
                else
                {
                    /// The offset is below the length, which is at most 32: the match repeats the bytes before it.
                    if ((match == pattern_end) & (offset == pattern_period))
                    {
                        /// The match continues the sequence of the previous one: its bytes are the bytes of `pattern`
                        /// from `pattern_shift`. The period is below 32 and the shift is at most 32: the indexes
                        /// are inside the row, and they are below the period.
                        pattern = _mm256_permutexvar_epi8(load32AVX512(LONG_PATTERN_INDEXES.rows[offset] + pattern_shift), pattern);
                    }
                    else
                    {
                        pattern = repeatFirstBytesAVX512(match - offset, offset);
                        pattern_period = offset;
                    }
                    store32AVX512(match, pattern);
                    pattern_end = match + match_code;
                    pattern_shift = match_code;
                }
                out = match + match_code;
                literal += literal_length;
                continue;
            }

            if (literal_length > MAX_LENGTH)
            {
                /// 33 and an escape: the first 32 literals are stored, the rest take (escape + 32) / 32 more pieces.
                const size_t escape = *escapes;
                ++escapes;
                literal_length = MAX_LENGTH + 1 + escape;
                const UInt8 * source = literal + 32;
                UInt8 * target = out + 32;
                for (size_t pieces = (escape + 32) >> 5; pieces != 0; --pieces)
                {
                    store32AVX512(target, load32AVX512(source));
                    source += 32;
                    target += 32;
                }
            }
            out += literal_length;
            literal += literal_length;

            /// The first 32 bytes of the match, from the offset clamped to the position.
            const size_t position = static_cast<size_t>(out - dst);
            const UInt8 * match_source = nullptr;
            if (NO_OVERLAP)
            {
                /// The offset is raised to min(match length code, 32), if the batch has not done it, and the position
                /// is at least as large.
                match_source = out - std::min(std::max(offset, std::min<size_t>(match_code, 32)), position);
                store32AVX512(out, load32AVX512(match_source));
            }
            else if (offset > position)
            {
                match_source = dst;
                store32AVX512(
                    out, position < match_code ? repeatFirstBytesAVX512(match_source, position) : load32AVX512(match_source));
            }
            else
            {
                match_source = out - offset;
                store32AVX512(out, offset < match_code ? repeatFirstBytesAVX512(match_source, offset) : load32AVX512(match_source));
            }
            size_t match_length = match_code;
            if (match_code > MAX_LENGTH)
            {
                /// A match of 33 or more bytes must have an offset of at least 32. It is copied anyway.
                if (!NO_OVERLAP && static_cast<size_t>(out - match_source) < 32)
                    invalid = true;
                const size_t escape = *escapes;
                ++escapes;
                match_length = MAX_LENGTH + 1 + escape;
                const UInt8 * source = match_source + 32;
                UInt8 * target = out + 32;
                for (size_t pieces = (escape + 32) >> 5; pieces != 0; --pieces)
                {
                    store32AVX512(target, load32AVX512(source));
                    source += 32;
                    target += 32;
                }
            }
            out += match_length;
        }

        tokens += count;
    } while (tokens != tokens_end);

    state.output_position = static_cast<size_t>(out - dst);
    state.literal_position = static_cast<size_t>(literal - literals);
    /// The first lane of `carry` is a UInt32: an offset has at most 24 bits.
    state.repeat_offset = static_cast<UInt32>(_mm_cvtsi128_si32(_mm512_castsi512_si128(carry)));
    state.invalid = state.invalid || invalid;
}

END_TARGET_SPECIFIC_CODE

#endif


/// The fast loop of the CPU: runs the operations `from` to `to` of a chunk from the positions `cursors`.
/// The requirements are those of `executeGeneric`. The loop with AVX-512 is chosen when the code runs, the other ones
/// when it is compiled. This function and the statistics of the streams above (`tokenStatisticsOfVectors`,
/// `lengthStatisticsOfVectors`, `offsetStatisticsOfVectors` and their versions with AVX-512) are all that depends
/// on the CPU in this file.
template <bool DELTA, bool NO_OVERLAP>
NO_INLINE void executeFast(
    UInt8 * dst, const UInt8 * literals, const Chunk & chunk, size_t from, size_t to, const Cursors & cursors, State & state)
{
#if MINLZ_SIMD_AVX512
    if (isArchSupported(TargetArch::x86_64_icelake))
    {
        executeAVX512<DELTA, NO_OVERLAP>(dst, literals, chunk, from, to, cursors, state);
        return;
    }
#endif
#if MINLZ_SIMD_NEON
    executeNEON<DELTA, NO_OVERLAP>(
        dst,
        literals,
        chunk.tokens + from,
        chunk.literal_lengths + cursors.literal_lengths,
        chunk.offset_symbols + cursors.offset_symbols,
        chunk.escapes + cursors.escapes,
        chunk.raw,
        cursors.raw_bits,
        to - from,
        state);
#elif MINLZ_SIMD_AVX2
    executeAVX2<DELTA, NO_OVERLAP>(
        dst,
        literals,
        chunk.tokens + from,
        chunk.literal_lengths + cursors.literal_lengths,
        chunk.offset_symbols + cursors.offset_symbols,
        chunk.escapes + cursors.escapes,
        chunk.raw,
        cursors.raw_bits,
        to - from,
        state);
#else
    executeGeneric<DELTA, NO_OVERLAP>(dst, literals, chunk, from, to, cursors, state);
#endif
}


/// Consecutive blocks of literals that are stored as is: the literals from `position` are the `count` bytes
/// at `offset` of the literal section. All three are below the size of the data, which is at most 8 MiB.
struct LiteralRun
{
    UInt32 position = 0;
    UInt32 offset = 0;
    UInt32 count = 0;
};

/// The decoder of one block. It lives on the stack of `decompress`, and so do the tables of the streams.
class BlockDecoder
{
public:
    BlockDecoder(const UInt8 * block_, size_t block_size_, UInt8 * dst_, size_t dst_size_, Scratch & scratch_)
        : block(block_)
        , block_size(block_size_)
        , dst(dst_)
        , dst_size(dst_size_)
        , scratch(scratch_)
    {
    }

    bool decode();

private:
    /// Reads the entries of the records of a section and finds their data in the section.
    struct Reader
    {
        /// The records that are not read yet.
        const UInt8 * records = nullptr;
        const UInt8 * records_end = nullptr;
        /// The start of the section.
        const UInt8 * data = nullptr;
        /// The position in the section of the data of the next entry, and the end of the data
        /// (where the records start).
        size_t position = 0;
        size_t end = 0;
    };

    /// What an entry says about its stream.
    struct Entry
    {
        /// The values if they are stored as is, the pivco block if not.
        const UInt8 * data = nullptr;
        size_t size = 0;
        size_t count = 0;
        bool stored = false;
    };

    /// The block from its flags byte.
    const UInt8 * const block;
    const size_t block_size;
    UInt8 * const dst;
    const size_t dst_size;
    Scratch & scratch;

    /// The current table of every stream of the chunks and of the literals, and whether the block has set it.
    Pivco::Table tables[STREAM_LITERALS + 1];
    bool has_table[STREAM_LITERALS + 1] = {};

    /** The scratch memory is one piece for the block, and it is as large as this block needs, not as large as
      * the format allows: the records of both sections are walked before anything is decoded (`measureLiterals`,
      * `measureChunks`) to find, as far as the records are well formed,
      * - the most values of every stream of the chunks that is not stored as is (such a stream is decoded into
      *   a buffer; a stream that is stored as is, is read in place);
      * - the most values of a pivco block (its decoder needs twice as many bytes);
      * - the number of the blocks of literals that are stored as is (for the list of their runs).
      * The walks stop at the first record that the decoding rejects for sure, and they count no more values
      * than a chunk that is accepted can have, so a block that is accepted never needs more. The decoding checks
      * that the values fit nevertheless (the checks marked with "never true for a valid block"): a block that
      * needs more is rejected there, earlier than the check that the walk relied on.
      * The literals get a buffer of the size of the data: see `literals_buffer`.
      */
    size_t stream_capacity[STREAM_ESCAPES + 1] = {};
    size_t pivco_capacity = 0;
    size_t runs_capacity = 0;

    /// The parts of the scratch memory.
    UInt8 * stream_buffers[STREAM_ESCAPES + 1] = {};
    /// The literals of the block in the order of the output. The blocks that are coded are decoded into the buffer,
    /// at the position of their first literal; the blocks that are stored as is stay in the section until a chunk
    /// needs them in the buffer.
    /// The buffer has `dst_size + PADDING` bytes. A block has fewer literals than that, but a chunk is run before
    /// its literals are counted (counting them is a pass over its operations), and the operations of a block that
    /// is not valid may read more literals than the block has. They cannot read more literals than they write bytes,
    /// though, and the chunk is known to fit into the destination. The block is rejected after the chunk.
    UInt8 * literals_buffer = nullptr;
    UInt8 * pivco_scratch = nullptr;
    /// `LiteralRun`s, not aligned: the runs of the blocks that are stored as is.
    /// The runs before `first_run` are behind the operations.
    UInt8 * runs = nullptr;
    size_t num_runs = 0;
    size_t first_run = 0;

    /// The literal section.
    const UInt8 * literal_section = nullptr;
    size_t literal_section_size = 0;
    /// The literals and the blocks of literals that are read so far.
    size_t num_literals = 0;
    size_t num_literal_blocks = 0;

    [[nodiscard]] LiteralRun getRun(size_t i) const { return unalignedLoad<LiteralRun>(runs + i * sizeof(LiteralRun)); }
    void setRun(size_t i, const LiteralRun & run) { unalignedStore<LiteralRun>(runs + i * sizeof(LiteralRun), run); }

    static bool openSection(const UInt8 * section, size_t section_size, Reader & reader);
    void measureLiterals(Reader reader);
    void measureChunks(Reader reader, size_t limit);

    bool readEntry(Reader & reader, size_t stream, size_t min_count, size_t max_count, Entry & entry);
    size_t readTable(size_t stream, size_t mode, const UInt8 * begin, const UInt8 * end);
    bool readChunkStream(Reader & reader, size_t stream, size_t min_count, size_t max_count, const UInt8 *& values, size_t & count);

    bool readLiterals(Reader & reader, size_t position, size_t need);
    const UInt8 * literalsOfChunk(size_t from, size_t to, size_t & base);
    void copyStoredLiterals(size_t from, size_t to);
    void copyLiterals(UInt8 * out, size_t from, size_t to);

    bool runOperations(Reader & reader, size_t limit, State & state, Reader & literal_reader);
    void runChunk(const Chunk & chunk, const UInt8 * literals, size_t output_size, State & state);
};


/// Splits every byte into two lengths of 4 bits, the lower one first.
ALWAYS_INLINE void unpackLengths(UInt8 * lengths, const UInt8 * bytes, size_t size)
{
    for (size_t i = 0; i < size; ++i)
    {
        lengths[2 * i] = bytes[i] & 15;
        lengths[2 * i + 1] = bytes[i] >> 4;
    }
}

/// Whether the lengths (up to 15, 0 for no code) are a complete code.
bool isCompleteCode(const UInt8 * lengths, size_t size)
{
    size_t sum = 0;
    for (size_t i = 0; i < size; ++i)
        if (lengths[i])
            sum += size_t(1) << (15 - lengths[i]);
    return sum == size_t(1) << 15;
}

/// Reads a new table of a stream at [begin, end) and makes it the current one.
/// Returns the size of the table, or 0 if it is not valid.
size_t BlockDecoder::readTable(size_t stream, size_t mode, const UInt8 * begin, const UInt8 * end)
{
    const size_t available = static_cast<size_t>(end - begin);
    /// The number of the values of the stream that can have a code.
    const size_t num_values = 2 * CODE_LENGTHS_BYTES[stream];
    alignas(8) UInt8 lengths[256] = {};
    size_t size = 0;

    if (mode == MODE_CODE_LENGTHS)
    {
        size = CODE_LENGTHS_BYTES[stream];
        if (available < size)
            return 0;
        unpackLengths(lengths, begin, size);
        /// The literal lengths and the offset symbols start from 1.
        if ((stream == STREAM_LITERAL_LENGTHS || stream == STREAM_OFFSET_SYMBOLS) && lengths[0] != 0)
            return 0;
    }
    else if (stream == STREAM_TOKENS)
    {
        /// 14 lengths of the groups of the match length codes, 4 lengths of the flags for the codes up to 31,
        /// 4 lengths of the flags for the codes 32 and 33. Each of the three must be a complete code.
        UInt8 class_lengths[2 * CLASS_LENGTHS_BYTES[STREAM_TOKENS]];
        size = CLASS_LENGTHS_BYTES[STREAM_TOKENS];
        if (available < size)
            return 0;
        unpackLengths(class_lengths, begin, size);
        if (!isCompleteCode(class_lengths, 14) || !isCompleteCode(class_lengths + 14, 4) || !isCompleteCode(class_lengths + 18, 4))
            return 0;
        const Layout & groups = LAYOUTS[STREAM_TOKENS];
        for (size_t token = 0; token < num_values; ++token)
        {
            const size_t code = token >> 2;
            const size_t group_length = class_lengths[groups.class_of[code]];
            const size_t flags_length = class_lengths[14 + 4 * (token >> 7) + (token & 3)];
            /// A token has no code if its group or its flags have none.
            const size_t length = group_length + groups.length_in_class[code] + flags_length;
            lengths[token] = static_cast<UInt8>((group_length != 0 && flags_length != 0) ? length : 0);
        }
    }
    else
    {
        const size_t layout_index = mode == MODE_DELTA_LENGTHS ? STREAM_DELTA : stream;
        const Layout & layout = LAYOUTS[layout_index];
        /// The class 0xFF, of the values outside of the range of the stream, has no code.
        UInt8 class_lengths[256] = {};
        size = CLASS_LENGTHS_BYTES[layout_index];
        /// An odd number of lengths ends with 4 bits of padding, which must be zero.
        if (available < size || ((layout.num_classes & 1) && (begin[size - 1] >> 4) != 0))
            return 0;
        unpackLengths(class_lengths, begin, size);
        for (size_t value = 0; value < num_values; ++value)
        {
            const size_t class_length = class_lengths[layout.class_of[value]];
            lengths[value] = static_cast<UInt8>(class_length != 0 ? class_length + layout.length_in_class[value] : 0);
        }
    }

    /// A single value must have the length 1: the table itself allows any length for it.
    /// The lengths are at most 15 + 7 here, so a sum of 8 of them fits into a byte, and the count misses only
    /// the lengths above 16, which the table rejects.
    size_t used = 0;
    size_t sum = 0;
    for (size_t i = 0; i < num_values; i += 8)
    {
        const UInt64 x = load64(lengths + i);
        used += countBits((x + 0x0F0F0F0F0F0F0F0FULL) & 0x1010101010101010ULL);
        sum += multiplyWithWraparound(x, ONES) >> 56;
    }
    if ((used == 1 && sum != 1) || !tables[stream].setLengths(lengths))
        return 0;
    has_table[stream] = true;
    return size;
}

/// The size of the table that follows an entry of a stream with the mode, which is from 1 to 4 (4 for the literals).
ALWAYS_INLINE size_t tableSize(size_t stream, size_t mode)
{
    if (mode == MODE_CURRENT)
        return 0;
    if (mode == MODE_CODE_LENGTHS)
        return CODE_LENGTHS_BYTES[stream];
    return CLASS_LENGTHS_BYTES[mode == MODE_DELTA_LENGTHS ? STREAM_DELTA : stream];
}

/// Reads the entry of a stream that must have from `min_count` to `max_count` values.
/// With a new table in the entry, the table becomes the current table of the stream.
bool BlockDecoder::readEntry(Reader & reader, size_t stream, size_t min_count, size_t max_count, Entry & entry)
{
    UInt64 header = 0;
    const size_t header_size = readVarint(reader.records, reader.records_end, header);
    if (!header_size || (header >> 3) > reader.end - reader.position)
        return false;
    reader.records += header_size;

    const size_t size = header >> 3;
    const size_t mode = header & 7;
    const UInt8 * data = reader.data + reader.position;
    reader.position += size;

    switch (mode)
    {
        case MODE_STORED:
            entry = Entry{.data = data, .size = size, .count = size, .stored = true};
            return size >= min_count && size <= max_count;
        case MODE_CURRENT:
            if (!has_table[stream])
                return false;
            break;
        case MODE_DELTA_LENGTHS:
            if (stream != STREAM_LITERALS)
                return false;
            [[fallthrough]];
        case MODE_CODE_LENGTHS:
        case MODE_CLASS_LENGTHS:
        {
            const size_t table_size = readTable(stream, mode, reader.records, reader.records_end);
            if (!table_size)
                return false;
            reader.records += table_size;
            break;
        }
        default:
            return false;
    }

    /// Only the tokens and the blocks of literals store the number of their values: the tokens say
    /// how many values the other streams have, and then `min_count` is `max_count`.
    entry = Entry{.data = data, .size = size, .count = min_count, .stored = false};
    if (stream == STREAM_TOKENS || stream == STREAM_LITERALS)
    {
        if (size < 2)
            return false;
        entry.count = unalignedLoadLittleEndian<UInt16>(data);
        entry.data += 2;
        entry.size -= 2;
        if (entry.count < min_count || entry.count > max_count)
            return false;
    }
    /// A pivco block has from 1 to 65535 values. The last check is never true for a valid block: see the scratch memory.
    return entry.count >= 1 && entry.count <= Pivco::MAX_BLOCK_SIZE && entry.count <= pivco_capacity;
}

/// Reads the entry of a stream of a chunk and gives its values: in the block if they are stored as is,
/// otherwise decoded into the buffer of the stream, with `PADDING` readable bytes after them.
bool BlockDecoder::readChunkStream(
    Reader & reader, size_t stream, size_t min_count, size_t max_count, const UInt8 *& values, size_t & count)
{
    Entry entry;
    if (!readEntry(reader, stream, min_count, max_count, entry))
        return false;
    count = entry.count;
    if (entry.stored)
    {
        values = entry.data;
        return true;
    }
    /// Never true for a valid block: see the scratch memory.
    if (unlikely(entry.count > stream_capacity[stream]))
        return false;
    UInt8 * const buffer = stream_buffers[stream];
    if (!Pivco::decode(buffer, entry.count, entry.data, entry.size, tables[stream], pivco_scratch))
        return false;
    /// The loops read up to 8 bytes after the values and use some of them as indexes before they drop the result.
    unalignedStoreLittleEndian<UInt64>(buffer + entry.count, 0);
    values = buffer;
    return true;
}


/// Finds the records of a section, which is: the data of the streams, the records, the size of the records.
bool BlockDecoder::openSection(const UInt8 * section, size_t section_size, Reader & reader)
{
    UInt64 records_size = 0;
    const size_t size_bytes = readReverseVarint(section, section + section_size, records_size);
    if (!size_bytes || records_size > section_size - size_bytes)
        return false;
    const size_t end = section_size - size_bytes - records_size;
    reader = Reader{
        .records = section + end,
        .records_end = section + section_size - size_bytes,
        .data = section,
        .position = 0,
        .end = end};
    return true;
}

/// Walks the records of the literal section as `readLiterals` will, without the tables and the pivco blocks,
/// and counts what the block needs of the scratch memory to decode its literals.
void BlockDecoder::measureLiterals(Reader reader)
{
    /// The number of the literals so far: a block of literals must fit into the data.
    size_t total = 0;
    for (size_t blocks = 0; blocks < MAX_LITERAL_BLOCKS && reader.records != reader.records_end; ++blocks)
    {
        UInt64 header = 0;
        const size_t header_size = readVarint(reader.records, reader.records_end, header);
        if (!header_size || (header >> 3) > reader.end - reader.position)
            break;
        reader.records += header_size;
        const size_t size = header >> 3;
        const size_t mode = header & 7;
        size_t count = size;
        if (mode != MODE_STORED)
        {
            if (mode > MODE_DELTA_LENGTHS || size < 2)
                break;
            const size_t table_size = tableSize(STREAM_LITERALS, mode);
            if (static_cast<size_t>(reader.records_end - reader.records) < table_size)
                break;
            reader.records += table_size;
            count = unalignedLoadLittleEndian<UInt16>(reader.data + reader.position);
        }
        if (count == 0 || count > std::min(Pivco::MAX_BLOCK_SIZE, dst_size - total))
            break;
        if (mode == MODE_STORED)
            ++runs_capacity;
        else
            pivco_capacity = std::max(pivco_capacity, count);
        total += count;
        reader.position += size;
    }
}

/// Walks the records of the LZ section as `runOperations` will, without the tables and the pivco blocks,
/// and counts what the block needs of the scratch memory for the streams of its chunks.
/// The number of the tokens of a chunk is in its record or at the start of its data. The other streams have
/// as many values as the tokens say, which is not known before the tokens are decoded, but it is at most one
/// literal length and one offset symbol per token, and two escapes.
void BlockDecoder::measureChunks(Reader reader, size_t limit)
{
    for (size_t chunks = 0; chunks < MAX_CHUNKS && reader.records != reader.records_end; ++chunks)
    {
        /// The flags of the chunk.
        ++reader.records;
        size_t num_tokens = 0;
        for (size_t stream = STREAM_TOKENS; stream <= STREAM_ESCAPES; ++stream)
        {
            UInt64 header = 0;
            const size_t header_size = readVarint(reader.records, reader.records_end, header);
            if (!header_size || (header >> 3) > reader.end - reader.position)
                return;
            reader.records += header_size;
            const size_t size = header >> 3;
            const size_t mode = header & 7;
            if (mode != MODE_STORED)
            {
                if (mode > MODE_CLASS_LENGTHS)
                    return;
                const size_t table_size = tableSize(stream, mode);
                if (static_cast<size_t>(reader.records_end - reader.records) < table_size)
                    return;
                reader.records += table_size;
            }
            if (stream == STREAM_TOKENS)
            {
                if (mode != MODE_STORED && size < 2)
                    return;
                num_tokens = mode == MODE_STORED ? size : unalignedLoadLittleEndian<UInt16>(reader.data + reader.position);
                /// Every operation writes at least one byte: a chunk with more operations than the data has bytes
                /// is rejected once its streams are read.
                if (num_tokens == 0 || num_tokens > limit || num_tokens > dst_size)
                    return;
            }
            if (mode != MODE_STORED)
            {
                /// More than 65535 escapes cannot be a pivco block, and every escape is for at least 33 bytes
                /// of the output.
                const size_t most = stream == STREAM_ESCAPES
                    ? std::min({2 * num_tokens, Pivco::MAX_BLOCK_SIZE, dst_size / (MAX_LENGTH + 1)})
                    : num_tokens;
                stream_capacity[stream] = std::max(stream_capacity[stream], most);
                pivco_capacity = std::max(pivco_capacity, most);
            }
            reader.position += size;
        }
        /// The raw bits of the offsets are stored as is.
        UInt64 header = 0;
        const size_t header_size = readVarint(reader.records, reader.records_end, header);
        if (!header_size || (header & 7) != MODE_STORED || (header >> 3) > reader.end - reader.position)
            return;
        reader.records += header_size;
        reader.position += header >> 3;
    }
}

/// Reads blocks of literals until there are `need` literals from `position`, or no blocks are left.
/// A block is decoded right before the chunk that reads it, while it is in the cache.
bool BlockDecoder::readLiterals(Reader & reader, size_t position, size_t need)
{
    while (reader.records != reader.records_end && num_literals - position < need)
    {
        if (num_literal_blocks == MAX_LITERAL_BLOCKS)
            return false;
        ++num_literal_blocks;

        const size_t offset = reader.position;
        Entry entry;
        if (!readEntry(reader, STREAM_LITERALS, 1, std::min(Pivco::MAX_BLOCK_SIZE, dst_size - num_literals), entry))
            return false;
        if (entry.stored)
        {
            /// The blocks follow each other in the section, so blocks in a row that are stored as is are one run.
            /// A run that the operations have left behind is not continued.
            LiteralRun last;
            if (num_runs > first_run)
                last = getRun(num_runs - 1);
            if (num_runs > first_run && last.offset + last.count == offset)
            {
                last.count += static_cast<UInt32>(entry.count);
                setRun(num_runs - 1, last);
            }
            else
            {
                /// Never true for a valid block: see the scratch memory.
                if (unlikely(num_runs == runs_capacity))
                    return false;
                setRun(num_runs, LiteralRun{
                    .position = static_cast<UInt32>(num_literals),
                    .offset = static_cast<UInt32>(offset),
                    .count = static_cast<UInt32>(entry.count)});
                ++num_runs;
            }
        }
        else if (!Pivco::decode(
                     literals_buffer + num_literals, entry.count, entry.data, entry.size, tables[STREAM_LITERALS], pivco_scratch))
        {
            return false;
        }
        num_literals += entry.count;
    }
    return true;
}

/// Copies the literals from `from` to `to` that are stored as is from the section to the buffer.
void BlockDecoder::copyStoredLiterals(size_t from, size_t to)
{
    for (size_t i = first_run; i < num_runs; ++i)
    {
        const LiteralRun run = getRun(i);
        if (run.position >= to)
            break;
        const size_t begin = std::max<size_t>(run.position, from);
        const size_t end = std::min<size_t>(run.position + run.count, to);
        if (begin < end)
            memcpy(literals_buffer + begin, literal_section + run.offset + (begin - run.position), end - begin);
    }
}

/// Gives the literals for a chunk that reads the literals from `from` to `to`: memory where the literal at the
/// position `base` is the first byte, and that is readable for `SLACK` bytes past the literal `to`.
/// A run of blocks that are stored as is, is read in place when it has all these literals and the section has
/// `PADDING` more bytes after them. Otherwise the stored literals of the chunk are copied to the buffer,
/// next to the decoded ones.
const UInt8 * BlockDecoder::literalsOfChunk(size_t from, size_t to, size_t & base)
{
    while (first_run < num_runs)
    {
        const LiteralRun run = getRun(first_run);
        if (run.position + run.count > from)
        {
            if (run.position <= from
                && to <= run.position + run.count
                && run.offset + (to - run.position) + PADDING <= literal_section_size)
            {
                base = run.position;
                return literal_section + run.offset;
            }
            break;
        }
        ++first_run;
    }
    /// The literals that the fast loop loads past `to` do not have to be right, so the copy ends at the last literal
    /// that is read so far.
    copyStoredLiterals(from, to + PADDING);
    base = 0;
    return literals_buffer;
}

/// Copies the literals from `from` to `to`, which are read, to `out`: from the buffer or from the section.
void BlockDecoder::copyLiterals(UInt8 * out, size_t from, size_t to)
{
    size_t position = from;
    for (size_t i = first_run; i < num_runs && position < to; ++i)
    {
        const LiteralRun run = getRun(i);
        if (run.position >= to)
            break;
        const size_t begin = std::max<size_t>(run.position, position);
        const size_t end = std::min<size_t>(run.position + run.count, to);
        if (begin >= end)
            continue;
        /// The literals before the run are decoded ones.
        if (position < begin)
            memcpy(out + (position - from), literals_buffer + position, begin - position);
        memcpy(out + (begin - from), literal_section + run.offset + (begin - run.position), end - begin);
        position = end;
    }
    if (position < to)
        memcpy(out + (position - from), literals_buffer + position, to - position);
}


/// The number of the first `count` operations that start before the position `MAX_LENGTH`, for a chunk
/// that starts at `position`, and the positions in the streams after them.
size_t operationsBeforeMaxLength(const Chunk & chunk, size_t position, size_t count, Cursors & cursors)
{
    size_t i = 0;
    for (; i < count && position < MAX_LENGTH; ++i)
    {
        const size_t token = chunk.tokens[i];
        if (token & 2)
        {
            size_t length = chunk.literal_lengths[cursors.literal_lengths];
            ++cursors.literal_lengths;
            if (length > MAX_LENGTH)
            {
                length += chunk.escapes[cursors.escapes];
                ++cursors.escapes;
            }
            position += length;
        }
        size_t length = token >> 2;
        if (length > MAX_LENGTH)
        {
            length += chunk.escapes[cursors.escapes];
            ++cursors.escapes;
        }
        if (!(token & 1))
        {
            cursors.raw_bits += OFFSET_TABLE[chunk.offset_symbols[cursors.offset_symbols]] >> 24;
            ++cursors.offset_symbols;
        }
        position += length;
    }
    return i;
}

/// The number of the operations of the chunk that end at least `SLACK` bytes before `limit`, and the positions
/// in the streams after them. `end` is the output position after the chunk, and `cursors` are the ends of the streams.
size_t operationsWithSlack(const Chunk & chunk, size_t end, size_t limit, Cursors & cursors)
{
    size_t count = chunk.num_tokens;
    while (count > 0 && end + SLACK > limit)
    {
        --count;
        const size_t token = chunk.tokens[count];
        size_t length = token >> 2;
        /// The escape of the match is after the escape of the literal length.
        if (length > MAX_LENGTH)
        {
            --cursors.escapes;
            length += chunk.escapes[cursors.escapes];
        }
        if (token & 2)
        {
            --cursors.literal_lengths;
            size_t literal_length = chunk.literal_lengths[cursors.literal_lengths];
            if (literal_length > MAX_LENGTH)
            {
                --cursors.escapes;
                literal_length += chunk.escapes[cursors.escapes];
            }
            length += literal_length;
        }
        if (!(token & 1))
        {
            --cursors.offset_symbols;
            cursors.raw_bits -= OFFSET_TABLE[chunk.offset_symbols[cursors.offset_symbols]] >> 24;
        }
        end -= length;
    }
    return count;
}

/// Runs the operations of a chunk, which write `output_size` bytes. The counts of the chunk are what its tokens read,
/// the output fits into the destination, and `literals` is readable for `SLACK` bytes past the literals
/// that the operations read.
void BlockDecoder::runChunk(const Chunk & chunk, const UInt8 * literals, size_t output_size, State & state)
{
    /// The operations up to `fast` end at least `SLACK` bytes before the end of the destination.
    size_t fast = chunk.num_tokens;
    Cursors after_fast{
        .literal_lengths = chunk.num_literal_lengths,
        .offset_symbols = chunk.num_offset_symbols,
        .escapes = chunk.num_escapes,
        .raw_bits = chunk.num_raw_bits};
    const size_t end = state.output_position + output_size;
    if (end + SLACK > dst_size)
        fast = operationsWithSlack(chunk, end, dst_size, after_fast);

    if (fast > 0)
    {
        if (!chunk.no_overlap)
        {
            if (chunk.delta)
                executeFast<true, false>(dst, literals, chunk, 0, fast, Cursors{}, state);
            else
                executeFast<false, false>(dst, literals, chunk, 0, fast, Cursors{}, state);
        }
        else
        {
            /// Before the position `MAX_LENGTH`, an offset that is clamped to the position can still make a match
            /// overlap its output, or the references of the literals repeat.
            size_t careful = 0;
            Cursors after_careful;
            if (state.output_position < MAX_LENGTH)
            {
                careful = operationsBeforeMaxLength(chunk, state.output_position, fast, after_careful);
                executeExactly(dst, literals, chunk, 0, careful, Cursors{}, state);
            }
            if (fast > careful)
            {
                if (chunk.delta)
                    executeFast<true, true>(dst, literals, chunk, careful, fast, after_careful, state);
                else
                    executeFast<false, true>(dst, literals, chunk, careful, fast, after_careful, state);
            }
        }
    }
    if (fast < chunk.num_tokens)
        executeExactly(dst, literals, chunk, fast, chunk.num_tokens, after_fast, state);
}

/// Runs the chunks of the LZ section, whose records are in `reader`, with the blocks of literals of `literal_reader`.
bool BlockDecoder::runOperations(Reader & reader, size_t limit, State & state, Reader & literal_reader)
{
    for (size_t chunk_index = 0; reader.records != reader.records_end; ++chunk_index)
    {
        const UInt8 flags = *reader.records;
        ++reader.records;
        if ((flags & 0xF0) || chunk_index == MAX_CHUNKS)
            return false;

        Chunk chunk;
        chunk.delta = flags & 1;
        chunk.no_overlap = flags & 2;

        if (!readChunkStream(reader, STREAM_TOKENS, 1, limit, chunk.tokens, chunk.num_tokens))
            return false;
        const TokenStatistics token_statistics = tokenStatistics(chunk.tokens, chunk.num_tokens);
        /// The first operation of a block has literals.
        if (!token_statistics.valid || (chunk_index == 0 && !(chunk.tokens[0] & 2)))
            return false;

        const size_t num_literal_lengths = token_statistics.with_literals;
        if (!readChunkStream(
                reader,
                STREAM_LITERAL_LENGTHS,
                num_literal_lengths,
                num_literal_lengths,
                chunk.literal_lengths,
                chunk.num_literal_lengths))
            return false;
        const LengthStatistics length_statistics = lengthStatistics(chunk.literal_lengths, chunk.num_literal_lengths);
        if (!length_statistics.valid)
            return false;

        const size_t num_offset_symbols = chunk.num_tokens - token_statistics.repeats;
        if (!readChunkStream(
                reader,
                STREAM_OFFSET_SYMBOLS,
                num_offset_symbols,
                num_offset_symbols,
                chunk.offset_symbols,
                chunk.num_offset_symbols))
            return false;
        const OffsetStatistics offset_statistics = offsetStatistics(chunk.offset_symbols, chunk.num_offset_symbols);
        if (!offset_statistics.valid)
            return false;

        const size_t num_escapes = token_statistics.escapes + length_statistics.escapes;
        if (!readChunkStream(reader, STREAM_ESCAPES, num_escapes, num_escapes, chunk.escapes, chunk.num_escapes))
            return false;
        /// An escape is any byte, so only their sum is needed.
        const size_t sum_of_escapes = lengthStatistics(chunk.escapes, chunk.num_escapes).sum;

        /// The raw bits are stored as is, and are exactly the bits that the offset symbols read, in whole bytes.
        chunk.num_raw_bits = offset_statistics.raw_bits;
        const size_t raw_size = (chunk.num_raw_bits + 7) >> 3;
        UInt64 raw_header = 0;
        const size_t raw_header_size = readVarint(reader.records, reader.records_end, raw_header);
        const size_t output_size = token_statistics.match_codes + length_statistics.sum + sum_of_escapes;
        if (!raw_header_size
            || raw_header != static_cast<UInt64>(raw_size) << 3
            || raw_size > reader.end - reader.position
            || state.output_position + output_size > dst_size
            || output_size < chunk.num_tokens)
            return false;
        reader.records += raw_header_size;
        chunk.raw = reader.data + reader.position;
        reader.position += raw_size;

        /// The literals of the chunk: at most this many. An escape of a literal length adds at most 255,
        /// and the escapes of the matches can add much more.
        const size_t need = length_statistics.sum + std::min(sum_of_escapes, 255 * length_statistics.escapes);
        if (state.literal_position + need > num_literals && !readLiterals(literal_reader, state.literal_position, need))
            return false;
        size_t base = 0;
        const UInt8 * literals = literalsOfChunk(state.literal_position, state.literal_position + need, base);

        state.literal_position -= base;
        runChunk(chunk, literals, output_size, state);
        state.literal_position += base;
        /// A chunk can read more literals than there are only when the blocks of literals have run out.
        /// It has read them inside the buffer, which is as large as the destination.
        if (state.invalid || state.literal_position > num_literals)
            return false;
    }
    return reader.position == reader.end;
}

bool BlockDecoder::decode()
{
    /// The most operations of a chunk.
    const size_t limit = std::min<size_t>(size_t(1024) << (block[0] & 7), MAX_CHUNK);
    const UInt8 * const body = block + 1;
    const size_t body_size = block_size - 1;

    UInt64 lz_size = 0;
    const size_t lz_size_bytes = readReverseVarint(body, body + body_size, lz_size);
    if (!lz_size_bytes || lz_size > body_size - lz_size_bytes)
        return false;

    literal_section = body + lz_size;
    literal_section_size = body_size - lz_size_bytes - lz_size;
    Reader literal_reader;
    Reader reader;
    if (!openSection(literal_section, literal_section_size, literal_reader) || (lz_size > 0 && !openSection(body, lz_size, reader)))
        return false;

    measureLiterals(literal_reader);
    if (lz_size > 0)
        measureChunks(reader, limit);

    /// The scratch memory: one piece. The small parts, which every chunk uses again, come first: their place
    /// does not depend on the size of the data, so they are in the cache when the caller gives the scratch memory
    /// of the previous block.
    size_t scratch_size = 0;
    auto reserve = [&](size_t size)
    {
        const size_t offset = scratch_size;
        scratch_size += (size + 63) & ~size_t(63);
        return offset;
    };
    size_t stream_offsets[STREAM_ESCAPES + 1];
    for (size_t stream = STREAM_TOKENS; stream <= STREAM_ESCAPES; ++stream)
        stream_offsets[stream] = reserve(stream_capacity[stream] ? stream_capacity[stream] + PADDING : 0);
    const size_t pivco_offset = reserve(pivco_capacity ? Pivco::decoderScratchSize(pivco_capacity) : 0);
    const size_t runs_offset = reserve(runs_capacity * sizeof(LiteralRun));
    const size_t literals_offset = reserve(dst_size + PADDING);

    UInt8 * const memory = scratch.get(Scratch::STREAMS, scratch_size);
    literals_buffer = memory + literals_offset;
    for (size_t stream = STREAM_TOKENS; stream <= STREAM_ESCAPES; ++stream)
        stream_buffers[stream] = memory + stream_offsets[stream];
    pivco_scratch = memory + pivco_offset;
    runs = memory + runs_offset;

    /// The first operation has literals, so a repeat offset of 0 (clamped to the position) is only possible
    /// for the references of the literals at the position 0, and they read this byte.
    dst[0] = 0;
    State state;
    if (lz_size > 0 && !runOperations(reader, limit, state, literal_reader))
        return false;

    /// The rest of the literals follow the last operation.
    if (!readLiterals(literal_reader, 0, std::numeric_limits<size_t>::max()))
        return false;
    if (num_literals == 0
        || literal_reader.position != literal_reader.end
        || state.output_position + (num_literals - state.literal_position) != dst_size)
        return false;
    copyLiterals(dst + state.output_position, state.literal_position, num_literals);
    return true;
}

}


bool decompress(const UInt8 * src, size_t src_size, UInt8 * dst, size_t dst_size, Scratch & scratch)
{
    if (src_size == 0 || dst_size == 0 || dst_size > MAX_BLOCK_SIZE)
        return false;
    /// The flags: the limit of the operations in a chunk is 0 to 6, the bits 3 and 4 are hints, the rest must be zero.
    const UInt8 flags = src[0];
    if ((flags & 0xE0) || (flags & 7) > 6)
        return false;

    BlockDecoder decoder(src, src_size, dst, dst_size, scratch);
    return decoder.decode();
}

}
