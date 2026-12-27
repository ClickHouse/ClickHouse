/** The encoders of this file are derived from the `minlz` crate, the implementation of MinLZ in Rust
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

#include <Compression/MinLZ.h>
#include <Compression/MinLZSIMDBlock.h>

#include <Common/Allocator.h>

#include <base/defines.h>
#include <base/simd.h>
#include <base/unaligned.h>

#include <base/MemorySanitizer.h>
#include <base/sanitizer_defs.h>

#if __has_include(<sanitizer/asan_interface.h>) && defined(ADDRESS_SANITIZER)
#    include <sanitizer/asan_interface.h>
#endif

#include <algorithm>
#include <bit>
#include <cstring>
#include <utility>

#if defined(__SSSE3__)
#    include <tmmintrin.h>
#elif CH_SIMD_ARM
#    include <arm_neon.h>
#endif

/** The block format (see SPEC.md in https://github.com/minio/minlz):
  *
  * byte 0, then the size of the data as a varint (0: the rest of the block is the data itself), then operations.
  * The two lower bits of the first byte of an operation are its kind:
  *
  * 0  literals or a repeat (bit 2). Bits 3-7: the length, 1 + value for 0..28;
  *    29, 30, 31: 30 + the next 1, 2, 3 bytes. A repeat is a copy from the offset of the previous copy.
  * 1  a copy with an offset of 1..1024: bits 2-5 the length (4 + value; 15: 18 + the byte after the offset),
  *    bits 6-7 and the next byte: the offset - 1.
  * 2  a copy with an offset of 64..65599: bits 2-7 the length (4 + value for 0..60;
  *    61, 62, 63: 64 + the 1, 2, 3 bytes after the offset), then two bytes: the offset - 64.
  * 3  bit 2 clear: 1..4 literals (bits 3-4, plus one) and a copy of 4..11 bytes (bits 5-7) with an offset
  *    of 64..65599 (the next two bytes), then the literals.
  *    bit 2 set: four bytes with 0..3 literals (bits 3-4), the length (bits 5-10, as for kind 2) and
  *    the offset - 65536 (bits 11-31), then the bytes of a long length, then the literals.
  *
  * The encoders are derived from the ones of the `minlz` crate (the notice is at the top of this file), which follow
  * the ones of the implementation in Go (https://github.com/minio/minlz, Apache License 2.0,
  * Copyright 2025 MinIO Inc.).
  */
namespace DB::MinLZ
{

namespace
{

constexpr size_t MAX_COPY1_OFFSET = 1024;
constexpr size_t MIN_COPY2_OFFSET = 64;
constexpr size_t MAX_COPY2_OFFSET = MIN_COPY2_OFFSET + 65535;
constexpr size_t MIN_COPY3_OFFSET = 65536;
constexpr size_t MAX_COPY3_OFFSET = (2 << 20) + 65535;

constexpr size_t MAX_COPY2_LITERALS = 4;
constexpr size_t MAX_COPY3_LITERALS = 3;
/// The longest copy that fits into an operation of kind 3 with an offset of two bytes.
constexpr size_t MAX_FUSED_COPY2_LENGTH = 11;

/// The encoders load eight bytes at a position, so they stop looking for matches this many bytes before the end.
constexpr size_t INPUT_MARGIN = 8;
/// Less data than this is stored as is.
constexpr size_t MIN_COMPRESSIBLE_SIZE = 16;

ALWAYS_INLINE UInt16 load16(const UInt8 * p) { return unalignedLoadLittleEndian<UInt16>(p); }
ALWAYS_INLINE UInt32 load32(const UInt8 * p) { return unalignedLoadLittleEndian<UInt32>(p); }
ALWAYS_INLINE UInt64 load64(const UInt8 * p) { return unalignedLoadLittleEndian<UInt64>(p); }
ALWAYS_INLINE void store16(UInt8 * p, UInt16 v) { unalignedStoreLittleEndian<UInt16>(p, v); }
ALWAYS_INLINE void store32(UInt8 * p, UInt32 v) { unalignedStoreLittleEndian<UInt32>(p, v); }

ALWAYS_INLINE void copy4(UInt8 * dst, const UInt8 * src) { memcpy(dst, src, 4); }
ALWAYS_INLINE void copy16(UInt8 * dst, const UInt8 * src) { memcpy(dst, src, 16); }


/// --- Encoder ---

/// The hash functions of the encoders: the lowest 4 to 8 bytes of `value`, multiplied by a constant modulo 2^32 or 2^64.
/// The multiplication wraps around on purpose.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 hash4(UInt64 value, UInt32 bits) { return (static_cast<UInt32>(value) * 2654435761U) >> (32 - bits); }
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 hash5(UInt64 value, UInt32 bits) { return static_cast<UInt32>(((value << 24) * 889523592379ULL) >> (64 - bits)); }
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 hash6(UInt64 value, UInt32 bits) { return static_cast<UInt32>(((value << 16) * 227718039650203ULL) >> (64 - bits)); }
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 hash7(UInt64 value, UInt32 bits) { return static_cast<UInt32>(((value << 8) * 58295818150454627ULL) >> (64 - bits)); }
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 hash8(UInt64 value, UInt32 bits) { return static_cast<UInt32>((value * 0xcf1bbcdcb7a56463ULL) >> (64 - bits)); }

/// Runs of literals up to this size are copied as this many bytes, if there is as much data.
/// (There is always as much place in the output: see `maxCompressedSize`.)
constexpr size_t MAX_SMALL_LITERALS = 32;

/// The functions below write an operation at `dst` and return the position after it.

ALWAYS_INLINE UInt8 * emitLiteral(UInt8 * dst, const UInt8 * literals, size_t length, const UInt8 * src_end)
{
    if (length == 0)
        return dst;

    const size_t value = length - 1;
    if (value < 29)
    {
        *dst = static_cast<UInt8>(value << 3);
        dst += 1;
    }
    else if (value < 29 + (1 << 8))
    {
        dst[0] = 29 << 3;
        dst[1] = static_cast<UInt8>(value - 29);
        dst += 2;
    }
    else if (value < 29 + (1 << 16))
    {
        dst[0] = 30 << 3;
        store16(dst + 1, static_cast<UInt16>(value - 29));
        dst += 3;
    }
    else
    {
        dst[0] = 31 << 3;
        store16(dst + 1, static_cast<UInt16>(value - 29));
        dst[3] = static_cast<UInt8>((value - 29) >> 16);
        dst += 4;
    }

    if (likely(length <= MAX_SMALL_LITERALS && static_cast<size_t>(src_end - literals) >= MAX_SMALL_LITERALS))
    {
        copy16(dst, literals);
        copy16(dst + 16, literals + 16);
    }
    else
        memcpy(dst, literals, length);
    return dst + length;
}

ALWAYS_INLINE UInt8 * emitRepeat(UInt8 * dst, size_t length)
{
    if (length < 30)
    {
        *dst = static_cast<UInt8>(((length - 1) << 3) | 4);
        return dst + 1;
    }

    length -= 30;
    if (length < (1 << 8))
    {
        dst[0] = (29 << 3) | 4;
        dst[1] = static_cast<UInt8>(length);
        return dst + 2;
    }
    if (length < (1 << 16))
    {
        dst[0] = (30 << 3) | 4;
        store16(dst + 1, static_cast<UInt16>(length));
        return dst + 3;
    }
    dst[0] = (31 << 3) | 4;
    store16(dst + 1, static_cast<UInt16>(length));
    dst[3] = static_cast<UInt8>(length >> 16);
    return dst + 4;
}

/// A copy with an offset of two bytes, without literals.
ALWAYS_INLINE UInt8 * emitCopy2(UInt8 * dst, size_t offset, size_t length)
{
    store16(dst + 1, static_cast<UInt16>(offset - MIN_COPY2_OFFSET));
    length -= 4;
    if (length <= 60)
    {
        dst[0] = static_cast<UInt8>((length << 2) | 2);
        return dst + 3;
    }

    length -= 60;
    if (length < (1 << 8))
    {
        dst[0] = (61 << 2) | 2;
        dst[3] = static_cast<UInt8>(length);
        return dst + 4;
    }
    if (length < (1 << 16))
    {
        dst[0] = (62 << 2) | 2;
        store16(dst + 3, static_cast<UInt16>(length));
        return dst + 5;
    }
    dst[0] = (63 << 2) | 2;
    store16(dst + 3, static_cast<UInt16>(length));
    dst[5] = static_cast<UInt8>(length >> 16);
    return dst + 6;
}

/// A copy with an offset of three bytes and a place for `literals` literals, which the caller writes after it.
ALWAYS_INLINE UInt8 * emitCopy3(UInt8 * dst, size_t offset, size_t length, size_t literals)
{
    UInt32 encoded = static_cast<UInt32>(((offset - MIN_COPY3_OFFSET) << 11) | 7 | (literals << 3));
    length -= 4;
    if (length <= 60)
    {
        store32(dst, encoded | static_cast<UInt32>(length << 5));
        return dst + 4;
    }

    length -= 60;
    if (length < (1 << 8))
    {
        store32(dst, encoded | (61 << 5));
        dst[4] = static_cast<UInt8>(length);
        return dst + 5;
    }
    if (length < (1 << 16))
    {
        store32(dst, encoded | (62 << 5));
        store16(dst + 4, static_cast<UInt16>(length));
        return dst + 6;
    }
    store32(dst, encoded | (63 << 5));
    store16(dst + 4, static_cast<UInt16>(length));
    dst[6] = static_cast<UInt8>(length >> 16);
    return dst + 7;
}

/// A copy without literals, in the shortest form for the offset.
ALWAYS_INLINE UInt8 * emitCopy(UInt8 * dst, size_t offset, size_t length)
{
    if (offset > MAX_COPY2_OFFSET)
        return emitCopy3(dst, offset, length, 0);

    if (offset <= MAX_COPY1_OFFSET)
    {
        const size_t stored_offset = (offset - 1) << 6;
        if (length < 15 + 4)
        {
            store16(dst, static_cast<UInt16>(stored_offset | ((length - 4) << 2) | 1));
            return dst + 2;
        }
        if (length < 256 + 18)
        {
            store16(dst, static_cast<UInt16>(stored_offset | (15 << 2) | 1));
            dst[2] = static_cast<UInt8>(length - 18);
            return dst + 3;
        }
        /// The rest of a long copy is a repeat.
        store16(dst, static_cast<UInt16>(stored_offset | (14 << 2) | 1));
        return emitRepeat(dst + 2, length - 18);
    }

    return emitCopy2(dst, offset, length);
}

/// 1 to 4 literals and a copy with an offset of two bytes.
/// The literals are written as four bytes: a match follows them in the data, and something follows them in the output.
ALWAYS_INLINE UInt8 * emitCopy2WithLiterals(UInt8 * dst, const UInt8 * literals, size_t literals_size, size_t offset, size_t length)
{
    store16(dst + 1, static_cast<UInt16>(offset - MIN_COPY2_OFFSET));
    const size_t stored_literals = (literals_size - 1) << 3;
    if (length > MAX_FUSED_COPY2_LENGTH)
    {
        /// The rest of a long copy is a repeat.
        dst[0] = static_cast<UInt8>(3 | ((MAX_FUSED_COPY2_LENGTH - 4) << 5) | stored_literals);
        copy4(dst + 3, literals);
        return emitRepeat(dst + 3 + literals_size, length - MAX_FUSED_COPY2_LENGTH);
    }

    dst[0] = static_cast<UInt8>(3 | ((length - 4) << 5) | stored_literals);
    copy4(dst + 3, literals);
    return dst + 3 + literals_size;
}

/// 1 to 3 literals and a copy with an offset of three bytes.
ALWAYS_INLINE UInt8 * emitCopy3WithLiterals(UInt8 * dst, const UInt8 * literals, size_t literals_size, size_t offset, size_t length)
{
    dst = emitCopy3(dst, offset, length, literals_size);
    copy4(dst, literals);
    return dst + literals_size;
}

/// The number of equal bytes at `src + s` and `src + candidate`, compared eight at a time while `s <= limit`.
/// Returns the new `s`.
ALWAYS_INLINE size_t extendMatch(const UInt8 * src, size_t s, size_t candidate, size_t limit)
{
    /// Most of the matches end in the first eight bytes.
    if (unlikely(s > limit))
        return s;
    {
        const UInt64 diff = load64(src + s) ^ load64(src + candidate);
        if (diff)
            return s + (std::countr_zero(diff) >> 3);
        s += 8;
        candidate += 8;
    }

    /// A long match: two steps at once.
    while (s + 8 <= limit)
    {
        const UInt64 diff0 = load64(src + s) ^ load64(src + candidate);
        const UInt64 diff1 = load64(src + s + 8) ^ load64(src + candidate + 8);
        if (diff0 | diff1)
        {
            const size_t length0 = static_cast<size_t>(std::countr_zero(diff0)) >> 3;
            const size_t length1 = 8 + (static_cast<size_t>(std::countr_zero(diff1)) >> 3);
            return s + (diff0 ? length0 : length1);
        }
        s += 16;
        candidate += 16;
    }

    while (s <= limit)
    {
        const UInt64 diff = load64(src + s) ^ load64(src + candidate);
        if (diff)
            return s + (std::countr_zero(diff) >> 3);
        s += 8;
        candidate += 8;
    }
    return s;
}

/// The same, up to the end of the data.
ALWAYS_INLINE size_t extendMatchToEnd(const UInt8 * src, size_t size, size_t s, size_t candidate)
{
    while (s < size)
    {
        if (size - s < 8)
        {
            if (src[s] == src[candidate])
            {
                ++s;
                ++candidate;
                continue;
            }
            break;
        }
        const UInt64 diff = load64(src + s) ^ load64(src + candidate);
        if (diff)
            return s + (std::countr_zero(diff) >> 3);
        s += 8;
        candidate += 8;
    }
    return s;
}

/// Level -1. One hash table of the positions of sequences of eight bytes; a match is at least eight bytes.
/// `Position` is UInt16 for data up to 64 KiB (then all offsets fit into two bytes), UInt32 otherwise.
/// Returns the size of the operations, or 0 if the data does not become smaller.
template <typename Position, UInt32 table_bits, UInt32 skip_log, size_t step>
ALWAYS_INLINE size_t encodeLevelMinus1(UInt8 * const dst, const UInt8 * const src, const size_t size, Position * const table)
{
    constexpr bool is_large = sizeof(Position) == 4;
    constexpr size_t max_fused_literals = is_large ? MAX_COPY3_LITERALS : MAX_COPY2_LITERALS;

    const size_t s_limit = size - INPUT_MARGIN;
    size_t dst_limit = 0;
    if constexpr (is_large)
    {
        dst_limit = size - (size >> 3) - 6;
    }
    else
    {
        if (size - (size >> 4) < 32)
            return 0;
        dst_limit = size - (size >> 4) - 32;
    }

    size_t next_emit = 0;
    size_t s = 1;
    UInt64 cv = load64(src + s);
    size_t repeat = 1;
    UInt8 * d = dst;

    auto used = [&] { return static_cast<size_t>(d - dst); };

    while (true)
    {
        size_t candidate = 0;
        while (true)
        {
            const size_t next_s = s + ((s - next_emit) >> skip_log) + step;
            if (next_s > s_limit)
                goto emit_remainder;

            const ssize_t min_src_pos = static_cast<ssize_t>(s) - static_cast<ssize_t>(MAX_COPY3_OFFSET);
            const UInt32 hash0 = hash8(cv, table_bits);
            const UInt64 cv1 = load64(src + s + 1);
            const UInt32 hash1 = hash8(cv1, table_bits);
            candidate = table[hash0];
            const size_t candidate1 = table[hash1];
            table[hash0] = static_cast<Position>(s);
            table[hash1] = static_cast<Position>(s + 1);
            const UInt64 cv2 = load64(src + s + 2);
            const UInt32 hash2 = hash8(cv2, table_bits);

            /// The previous offset at the next position.
            if (static_cast<UInt32>(cv1) == load32(src + s - repeat + 1))
            {
                size_t base = s + 1;
                size_t i = base - repeat;
                while (base > next_emit && i > 0 && src[i - 1] == src[base - 1])
                {
                    --i;
                    --base;
                }
                if (used() + (base - next_emit) > dst_limit)
                    return 0;
                d = emitLiteral(d, src + next_emit, base - next_emit, src + size);

                s = extendMatch(src, s + 4 + 1, s - repeat + 4 + 1, s_limit);
                d = emitRepeat(d, s - base);
                next_emit = s;
                if (s >= s_limit)
                    goto emit_remainder;
                cv = load64(src + s);
                continue;
            }

            if ((!is_large || static_cast<ssize_t>(candidate) >= min_src_pos) && cv == load64(src + candidate))
                break;
            candidate = table[hash2];
            if ((!is_large || static_cast<ssize_t>(candidate1) > min_src_pos) && cv1 == load64(src + candidate1))
            {
                table[hash2] = static_cast<Position>(s + 2);
                candidate = candidate1;
                s += 1;
                break;
            }
            table[hash2] = static_cast<Position>(s + 2);
            if ((!is_large || static_cast<ssize_t>(candidate) >= min_src_pos + 2) && cv2 == load64(src + candidate))
            {
                s += 2;
                break;
            }

            cv = load64(src + next_s);
            s = next_s;
        }

        {
            const size_t base = s;
            repeat = base - candidate;
            s = extendMatch(src, s + 8, candidate + 8, s_limit);
            const size_t length = s - base;

            if (next_emit != base)
            {
                const size_t literals = base - next_emit;
                if (literals > max_fused_literals || repeat < MIN_COPY2_OFFSET)
                {
                    if (used() + literals > dst_limit)
                        return 0;
                    d = emitLiteral(d, src + next_emit, literals, src + size);
                    d = emitCopy(d, repeat, length);
                }
                else if (repeat <= MAX_COPY2_OFFSET)
                    d = emitCopy2WithLiterals(d, src + next_emit, literals, repeat, length);
                else
                    d = emitCopy3WithLiterals(d, src + next_emit, literals, repeat, length);
            }
            else
                d = emitCopy(d, repeat, length);
        }

        /// Matches right after a match.
        while (true)
        {
            next_emit = s;
            if (s >= s_limit)
                goto emit_remainder;
            if (used() > dst_limit)
                return 0;

            const UInt32 previous_hash = hash8(load64(src + s - 2), table_bits);
            const UInt64 x = load64(src + s);
            const UInt32 current_hash = hash8(x, table_bits);
            candidate = table[current_hash];
            table[previous_hash] = static_cast<Position>(s - 2);
            table[current_hash] = static_cast<Position>(s);
            if ((is_large && s - candidate > MAX_COPY3_OFFSET) || x != load64(src + candidate))
            {
                cv = load64(src + s + 1);
                s += 1;
                break;
            }

            repeat = s - candidate;
            const size_t base = s;
            s = extendMatch(src, s + 8, candidate + 8, s_limit);
            d = emitCopy(d, repeat, s - base);
        }
    }

emit_remainder:
    if (next_emit < size)
    {
        if (used() + size - next_emit > dst_limit)
            return 0;
        d = emitLiteral(d, src + next_emit, size - next_emit, src + size);
    }
    return used();
}

/// Level 1. One hash table of the positions of sequences of six bytes (five for data up to 64 KiB);
/// a match is at least four bytes.
template <typename Position, UInt32 table_bits, UInt32 skip_log>
ALWAYS_INLINE size_t encodeLevel1(UInt8 * const dst, const UInt8 * const src, const size_t size, Position * const table)
{
    constexpr bool is_large = sizeof(Position) == 4;
    constexpr size_t max_fused_literals = is_large ? MAX_COPY3_LITERALS : MAX_COPY2_LITERALS;

    auto hash = [](UInt64 value) ALWAYS_INLINE { return is_large ? hash6(value, table_bits) : hash5(value, table_bits); };

    const size_t s_limit = size - INPUT_MARGIN;
    const size_t dst_limit = size - (size >> 5) - 6;

    size_t next_emit = 0;
    size_t s = 1;
    UInt64 cv = load64(src + s);
    size_t repeat = 1;
    UInt8 * d = dst;

    auto used = [&] { return static_cast<size_t>(d - dst); };

    while (true)
    {
        size_t candidate = 0;
        while (true)
        {
            const size_t next_s = s + ((s - next_emit) >> skip_log) + 4;
            if (next_s > s_limit)
                goto emit_remainder;

            const UInt32 hash0 = hash(cv);
            const UInt32 hash1 = hash(cv >> 8);
            const size_t candidate0 = table[hash0];
            const size_t candidate1 = table[hash1];
            table[hash0] = static_cast<Position>(s);
            table[hash1] = static_cast<Position>(s + 1);
            const UInt32 hash2 = hash(cv >> 16);

            /// The previous offset at the next position.
            if (static_cast<UInt32>(cv >> 8) == load32(src + s - repeat + 1))
            {
                size_t base = s + 1;
                size_t i = base - repeat;
                while (base > next_emit && i > 0 && src[i - 1] == src[base - 1])
                {
                    --i;
                    --base;
                }
                if (used() + (base - next_emit) > dst_limit)
                    return 0;
                d = emitLiteral(d, src + next_emit, base - next_emit, src + size);

                s = extendMatch(src, s + 4 + 1, s - repeat + 4 + 1, s_limit);
                d = emitRepeat(d, s - base);
                next_emit = s;
                if (s >= s_limit)
                    goto emit_remainder;
                cv = load64(src + s);
                continue;
            }

            if ((!is_large || candidate0 + MAX_COPY3_OFFSET >= s) && static_cast<UInt32>(cv) == load32(src + candidate0))
            {
                candidate = candidate0;
                break;
            }
            const size_t candidate2 = table[hash2];
            if ((!is_large || candidate1 + MAX_COPY3_OFFSET > s) && static_cast<UInt32>(cv >> 8) == load32(src + candidate1))
            {
                table[hash2] = static_cast<Position>(s + 2);
                candidate = candidate1;
                s += 1;
                break;
            }
            table[hash2] = static_cast<Position>(s + 2);
            if ((!is_large || candidate2 + MAX_COPY3_OFFSET >= s + 2) && static_cast<UInt32>(cv >> 16) == load32(src + candidate2))
            {
                candidate = candidate2;
                s += 2;
                break;
            }

            cv = load64(src + next_s);
            s = next_s;
        }

        {
            /// Extend the match backwards.
            while (candidate > 0 && s > next_emit && src[candidate - 1] == src[s - 1])
            {
                --candidate;
                --s;
            }

            const size_t base = s;
            repeat = base - candidate;
            s = extendMatch(src, s + 4, candidate + 4, s_limit);
            const size_t length = s - base;

            if (next_emit != base)
            {
                const size_t literals = base - next_emit;
                if (literals > max_fused_literals || repeat < MIN_COPY2_OFFSET)
                {
                    if (used() + literals > dst_limit)
                        return 0;
                    d = emitLiteral(d, src + next_emit, literals, src + size);
                    d = emitCopy(d, repeat, length);
                }
                else if (repeat <= MAX_COPY2_OFFSET)
                    d = emitCopy2WithLiterals(d, src + next_emit, literals, repeat, length);
                else
                    d = emitCopy3WithLiterals(d, src + next_emit, literals, repeat, length);
            }
            else
                d = emitCopy(d, repeat, length);
        }

        /// Matches right after a match.
        while (true)
        {
            next_emit = s;
            if (s >= s_limit)
                goto emit_remainder;

            const UInt64 x = load64(src + s - 2);
            if (used() > dst_limit)
                return 0;

            const UInt32 previous_hash = hash(x);
            const UInt64 current = x >> 16;
            const UInt32 current_hash = hash(current);
            candidate = table[current_hash];
            table[previous_hash] = static_cast<Position>(s - 2);
            table[current_hash] = static_cast<Position>(s);
            if ((is_large && s - candidate > MAX_COPY3_OFFSET) || static_cast<UInt32>(current) != load32(src + candidate))
            {
                cv = load64(src + s + 1);
                s += 1;
                break;
            }

            repeat = s - candidate;
            const size_t base = s;
            s = extendMatch(src, s + 4, candidate + 4, s_limit);
            d = emitCopy(d, repeat, s - base);
        }
    }

emit_remainder:
    if (next_emit < size)
    {
        if (used() + size - next_emit > dst_limit)
            return 0;
        d = emitLiteral(d, src + next_emit, size - next_emit, src + size);
    }
    return used();
}

/// Level 2. Two hash tables: of the positions of long sequences (seven bytes; six for data up to 64 KiB)
/// and of short ones (four bytes).
template <typename Position, UInt32 long_table_bits, UInt32 short_table_bits>
ALWAYS_INLINE size_t encodeLevel2(
    UInt8 * const dst, const UInt8 * const src, const size_t size, Position * const long_table, Position * const short_table)
{
    constexpr bool is_large = sizeof(Position) == 4;

    auto hashLong = [](UInt64 value) ALWAYS_INLINE
    {
        return is_large ? hash7(value, long_table_bits) : hash6(value, long_table_bits);
    };
    auto hashShort = [](UInt64 value) ALWAYS_INLINE { return hash4(value, short_table_bits); };

    const size_t s_limit = size - INPUT_MARGIN;
    const size_t dst_limit = size - (size >> 5) - 6;

    size_t next_emit = 0;
    size_t s = 1;
    UInt64 cv = load64(src + s);
    size_t repeat = 1;
    UInt8 * d = dst;

    auto used = [&] { return static_cast<size_t>(d - dst); };

    while (true)
    {
        size_t candidate = 0;
        size_t next_s = 0;
        while (true)
        {
            /// Blocks can be long: limit the step.
            if constexpr (is_large)
                next_s = s + std::min<size_t>(((s - next_emit) >> 7) + 1, 100);
            else
                next_s = s + ((s - next_emit) >> 7) + 1;
            if (next_s > s_limit)
                goto emit_remainder;

            const ssize_t min_src_pos = static_cast<ssize_t>(s) - static_cast<ssize_t>(MAX_COPY3_OFFSET) + 1;
            const UInt32 long_hash = hashLong(cv);
            const UInt32 short_hash = hashShort(cv);
            const size_t long_candidate = long_table[long_hash];
            const size_t short_candidate = short_table[short_hash];
            long_table[long_hash] = static_cast<Position>(s);
            short_table[short_hash] = static_cast<Position>(s);

            const UInt64 long_value = load64(src + long_candidate);
            const UInt64 short_value = load64(src + short_candidate);

            /// Eight bytes at the long candidate.
            if ((!is_large || static_cast<ssize_t>(long_candidate) > min_src_pos) && cv == long_value)
            {
                candidate = long_candidate;
                break;
            }

            /// The previous offset at the next position.
            constexpr UInt64 repeat_mask = 0x000000ffffffff00ULL;
            if (repeat > 0 && s >= repeat && (cv & repeat_mask) == (load64(src + s - repeat) & repeat_mask))
            {
                size_t base = s + 1;
                size_t i = base - repeat;
                while (base > next_emit && i > 0 && src[i - 1] == src[base - 1])
                {
                    --i;
                    --base;
                }
                if (used() + (base - next_emit) > dst_limit)
                    return 0;
                d = emitLiteral(d, src + next_emit, base - next_emit, src + size);

                s = extendMatchToEnd(src, size, s + 4 + 1, s - repeat + 4 + 1);
                d = emitRepeat(d, s - base);
                next_emit = s;
                if (s >= s_limit)
                    goto emit_remainder;

                /// Add the positions inside the match to the tables.
                size_t index0 = base + 1;
                size_t index1 = s >= 2 ? s - 2 : 0;
                while (index0 < index1)
                {
                    const UInt64 cv0 = load64(src + index0);
                    const UInt64 cv1 = load64(src + index1);
                    long_table[hashLong(cv0)] = static_cast<Position>(index0);
                    short_table[hashShort(cv0 >> 8)] = static_cast<Position>(index0 + 1);
                    long_table[hashLong(cv1)] = static_cast<Position>(index1);
                    short_table[hashShort(cv1 >> 8)] = static_cast<Position>(index1 + 1);
                    index0 += 2;
                    index1 = index1 >= 2 ? index1 - 2 : 0;
                }

                cv = load64(src + s);
                continue;
            }

            /// Four bytes at the long candidate.
            if ((!is_large || static_cast<ssize_t>(long_candidate) >= min_src_pos) && static_cast<UInt32>(cv) == static_cast<UInt32>(long_value))
            {
                candidate = long_candidate;
                break;
            }

            /// Four bytes at the short candidate. Then a long candidate at the next position is preferred.
            if ((!is_large || static_cast<ssize_t>(short_candidate) >= min_src_pos) && static_cast<UInt32>(cv) == static_cast<UInt32>(short_value))
            {
                const UInt32 next_long_hash = hashLong(cv >> 8);
                const size_t next_long_candidate = long_table[next_long_hash];
                long_table[next_long_hash] = static_cast<Position>(s + 1);
                if ((!is_large || static_cast<ssize_t>(next_long_candidate) > min_src_pos)
                    && static_cast<UInt32>(cv >> 8) == load32(src + next_long_candidate))
                {
                    candidate = next_long_candidate;
                    s += 1;
                    break;
                }
                candidate = short_candidate;
                break;
            }

            cv = load64(src + next_s);
            s = next_s;
        }

        /// Extend the match backwards.
        while (candidate > 0 && s > next_emit && src[candidate - 1] == src[s - 1])
        {
            --candidate;
            --s;
        }

        if (used() + (s - next_emit) > dst_limit)
            return 0;

        const size_t base = s;
        const size_t offset = base - candidate;
        s = extendMatchToEnd(src, size, s + 4, candidate + 4);

        if constexpr (is_large)
        {
            /// A copy of four bytes with an offset of three bytes does not make the data smaller.
            if (offset > 65535 && s - base <= 4 && repeat != offset)
            {
                s = next_s + 1;
                if (s >= s_limit)
                    goto emit_remainder;
                cv = load64(src + s);
                continue;
            }
        }

        {
            const size_t literals = base - next_emit;
            const size_t length = s - base;
            if (literals != 0)
            {
                if (offset <= MAX_COPY2_OFFSET)
                {
                    if (literals > MAX_COPY2_LITERALS || offset < MIN_COPY2_OFFSET)
                    {
                        d = emitLiteral(d, src + next_emit, literals, src + size);
                        d = emitCopy(d, offset, length);
                    }
                    else
                        d = emitCopy2WithLiterals(d, src + next_emit, literals, offset, length);
                }
                else if (literals > MAX_COPY3_LITERALS)
                {
                    d = emitLiteral(d, src + next_emit, literals, src + size);
                    d = emitCopy(d, offset, length);
                }
                else
                    d = emitCopy3WithLiterals(d, src + next_emit, literals, offset, length);
            }
            else
                d = emitCopy(d, offset, length);
        }
        repeat = offset;

        next_emit = s;
        if (s >= s_limit)
            goto emit_remainder;
        if (used() > dst_limit)
            return 0;

        {
            /// Add the positions inside the match to the tables: both ends to both tables,
            /// and positions in between to the long one.
            size_t index0 = base + 1;
            size_t index1 = s - 2;
            const UInt64 cv0 = load64(src + index0);
            const UInt64 cv1 = load64(src + index1);
            long_table[hashLong(cv0)] = static_cast<Position>(index0);
            short_table[hashShort(cv0 >> 8)] = static_cast<Position>(index0 + 1);
            long_table[hashLong(cv1)] = static_cast<Position>(index1);
            short_table[hashShort(cv1 >> 8)] = static_cast<Position>(index1 + 1);
            index0 += 1;
            index1 = index1 >= 1 ? index1 - 1 : 0;

            cv = load64(src + s);

            size_t index2 = (index0 + index1 + 1) >> 1;
            while (index2 < index1)
            {
                long_table[hashLong(load64(src + index0))] = static_cast<Position>(index0);
                long_table[hashLong(load64(src + index2))] = static_cast<Position>(index2);
                index0 += 2;
                index2 += 2;
            }
        }
    }

emit_remainder:
    if (next_emit < size)
    {
        if (used() + size - next_emit > dst_limit)
            return 0;
        d = emitLiteral(d, src + next_emit, size - next_emit, src + size);
    }
    return used();
}

/// The tables for data above 64 KiB are too large for the stack: they are in the scratch memory, and are cleared
/// for every block.
///
/// The memory is cleared with `memset`. (A `VectorWithMemoryTracking` of zeros, like a `std::vector`,
/// is filled by a loop over the elements, which takes several times longer:
/// https://github.com/ClickHouse/ClickHouse/issues/137569)
template <typename Position>
Position * clearedTable(UInt8 * memory, size_t size)
{
    memset(memory, 0, size * sizeof(Position));
    return reinterpret_cast<Position *>(memory);
}

template <typename Position>
Position * clearedTable(Scratch & scratch, size_t size)
{
    return clearedTable<Position>(scratch.get(Scratch::TABLES, size * sizeof(Position)), size);
}

NO_INLINE size_t encodeLevelMinus1Large(UInt8 * dst, const UInt8 * src, size_t size, Scratch & scratch)
{
    constexpr UInt32 table_bits = 13;
    return encodeLevelMinus1<UInt32, table_bits, 5, 5>(dst, src, size, clearedTable<UInt32>(scratch, 1 << table_bits));
}

NO_INLINE size_t encodeLevelMinus1Small(UInt8 * dst, const UInt8 * src, size_t size)
{
    constexpr UInt32 table_bits = 12;
    UInt16 table[1 << table_bits]{};
    return encodeLevelMinus1<UInt16, table_bits, 4, 4>(dst, src, size, table);
}

NO_INLINE size_t encodeLevel1Large(UInt8 * dst, const UInt8 * src, size_t size, Scratch & scratch)
{
    constexpr UInt32 table_bits = 15;
    return encodeLevel1<UInt32, table_bits, 6>(dst, src, size, clearedTable<UInt32>(scratch, 1 << table_bits));
}

template <UInt32 table_bits>
NO_INLINE size_t encodeLevel1Small(UInt8 * dst, const UInt8 * src, size_t size)
{
    UInt16 table[1 << table_bits]{};
    return encodeLevel1<UInt16, table_bits, 5>(dst, src, size, table);
}

NO_INLINE size_t encodeLevel2Large(UInt8 * dst, const UInt8 * src, size_t size, Scratch & scratch)
{
    constexpr UInt32 long_table_bits = 17;
    constexpr UInt32 short_table_bits = 14;
    /// Both tables in one piece of the scratch memory, the long one first.
    constexpr size_t long_table_size = size_t(1) << long_table_bits;
    constexpr size_t short_table_size = size_t(1) << short_table_bits;
    UInt8 * const memory = scratch.get(Scratch::TABLES, (long_table_size + short_table_size) * sizeof(UInt32));
    UInt32 * const long_table = clearedTable<UInt32>(memory, long_table_size);
    UInt32 * const short_table = clearedTable<UInt32>(memory + long_table_size * sizeof(UInt32), short_table_size);
    return encodeLevel2<UInt32, long_table_bits, short_table_bits>(dst, src, size, long_table, short_table);
}

NO_INLINE size_t encodeLevel2Small(UInt8 * dst, const UInt8 * src, size_t size, Scratch & scratch)
{
    constexpr UInt32 long_table_bits = 15;
    constexpr UInt32 short_table_bits = 12;
    UInt16 short_table[1 << short_table_bits]{};
    return encodeLevel2<UInt16, long_table_bits, short_table_bits>(
        dst, src, size, clearedTable<UInt16>(scratch, 1 << long_table_bits), short_table);
}

/// The data of up to this size has tables of positions of 16 bits, which are on the stack, except for the long table
/// of the level 2.
constexpr size_t MAX_SMALL_SIZE = 64 << 10;

/// Writes the operations for the data. Returns their size, or 0 if the data does not become smaller.
/// What takes memory from the scratch here is what `needsScratchToCompress` tells.
size_t encodeOperations(UInt8 * dst, const UInt8 * src, size_t size, int level, Scratch & scratch)
{
    const bool is_small = size <= MAX_SMALL_SIZE;
    switch (level)
    {
        case -1:
            return is_small ? encodeLevelMinus1Small(dst, src, size) : encodeLevelMinus1Large(dst, src, size, scratch);
        case 1:
            if (size <= (2 << 10))
                return encodeLevel1Small<10>(dst, src, size);
            return is_small ? encodeLevel1Small<13>(dst, src, size) : encodeLevel1Large(dst, src, size, scratch);
        default:
            return is_small ? encodeLevel2Small(dst, src, size, scratch) : encodeLevel2Large(dst, src, size, scratch);
    }
}


/** --- Decoder ---
  *
  * The start and the end of a block are decoded with a check of every byte (`decodeCarefully`).
  * The rest is decoded by two fast loops, which read an operation with one load of eight bytes and write
  * an operation of up to 32 bytes with two copies of 16 bytes, without checks: there are margins for that.
  * Which of the two loops is faster depends on the data.
  *
  * The kinds of operations in real data often follow each other without a pattern, so a branch on the kind
  * is mispredicted for most of the operations. The first loop (`decodeWithTables`) has no such branch: it takes
  * what it needs from tables by the first byte of the operation. It takes about the same time for every
  * short operation, whatever the order of the kinds is. An operation that is not short (seven and more
  * literals, or a long length) costs it a mispredicted branch on top of that.
  *
  * The second loop (`decodeWithBranches`) has a branch for every kind. It costs almost nothing but its
  * mispredicted branches. It is the faster one where runs of seven and more literals are frequent, as in text
  * and JSON after the fastest encoder: there the runs and the copies take turns, which a processor predicts.
  *
  * So the choice is by the share of the runs of seven and more literals among the operations, and it is made
  * again all the time: the parts of a block differ. The other operations that are not short, the ones with
  * a long length, do not count. Where they are frequent (columns of long runs of equal values), the kinds
  * still follow each other without a pattern, and the first loop is the faster one.
  */

/// Makes the compiler compute the value at this place, and not later where it is used.
#if defined(__GNUC__)
#    define KEEP_HERE(value) __asm__ volatile("" : : "r"(value)) /// NOLINT
#else
#    define KEEP_HERE(value)
#endif

/// The fast loops run while this many bytes remain both in the block and in the output.
/// It is enough for two short operations (up to 30 bytes of the block and 36 bytes of output each:
/// up to four literals and two copies of 16 bytes), or for a short one and then one of any kind,
/// where what is longer than a short operation is checked.
constexpr size_t DECODER_MARGIN = 80;
/// The fast loops also need this many bytes of output before them: a copy with a shorter offset repeats them.
constexpr size_t DECODER_HISTORY = 16;
/// Runs of literals up to this size are copied in place, in steps of 32 bytes.
constexpr size_t MAX_INLINE_LITERALS = 192;

/// `a - b` that wraps around on purpose when `a < b`, so that `a - b <= c` checks `b <= a && a <= b + c`
/// with one comparison.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW size_t subtractWithWraparound(size_t a, size_t b) { return a - b; }

/// The loop without branches counts the runs of seven and more literals, and after this many of them
/// it gives way to the loop with branches if there were less than three short operations for one such run.
constexpr size_t DECODER_LONG_LITERALS_LIMIT = 16;
constexpr size_t DECODER_SHORT_PER_LONG_LITERALS = 3;
/// The loop with branches looks at this many operations, and gives way if less than a fifth of them are such runs.
constexpr size_t DECODER_WINDOW = 256;
constexpr size_t DECODER_WINDOW_PER_LONG_LITERALS = 5;

/** What the first byte of an operation tells, for the loop without branches.
  *
  * What limits that loop is the time from one operation to the next: the first byte of the next operation
  * is known only after the size of this one. So that chain is short: a shift of the eight bytes of the operation
  * by a value from the table (they contain the next first byte, if the operation is shorter than eight bytes),
  * a bit field that makes an offset in the table out of the byte, and the load from the table.
  */
struct OperationTables
{
    /// Bits 0-5: the place of the first byte of the next operation in the eight bytes of this one
    ///   (the size of the operation with its literals, in bits). A shift takes its lower six bits as is.
    /// Bit 7: the next operation is not in the eight bytes of this one (seven and more literals).
    /// Bits 8-15: the size of the operation with its literals.
    /// Bits 16-23: the number of literals before the copy, in an operation that has both.
    /// Bits 24-31: where the upper bits of the length are, for a copy with an offset of three bytes
    ///   (its length does not fit into the first byte).
    /// Bits 32-37: the place of the literals before the copy in the eight bytes.
    /// Bits 56-63: the number of bytes to copy: the literals of an operation of literals, or the length of a copy;
    ///   LONG for the operations with a part of the length in the bytes that follow.
    alignas(64) UInt64 sizes[256];
    /// Bits 0-5: the place of the offset in the eight bytes. Bits 8-28: its mask (zero: the operation has
    /// no offset). Bits 32-48: what to add to it. For literals: an offset that is always possible in the loop.
    alignas(64) UInt64 offsets[256];
    /// Whether the operation is a run of seven and more literals: the loops count them to choose between themselves.
    UInt8 is_long_literals[256];

    static constexpr UInt64 LONG = 255;
    static constexpr UInt64 FAR = 0x80;

    constexpr OperationTables()
        : sizes{}, offsets{}, is_long_literals{}
    {
        for (size_t tag = 0; tag < 256; ++tag)
        {
            UInt64 advance = 0;
            UInt64 literals = 0;
            UInt64 literals_shift = 0;
            UInt64 length = 0;
            UInt64 length_mask = 0;
            UInt64 offset_shift = 0;
            UInt64 offset_mask = 0;
            UInt64 offset_base = 0;

            switch (tag & 3)
            {
                case 0:
                {
                    const size_t stored = tag >> 3;
                    const bool is_repeat = tag & 4;
                    advance = is_repeat ? 1 : 1 + stored + 1;
                    length = stored >= 29 ? LONG : stored + 1;
                    if (!is_repeat)
                        offset_base = DECODER_HISTORY;
                    break;
                }
                case 1:
                {
                    const size_t stored = (tag >> 2) & 15;
                    length = stored == 15 ? LONG : stored + 4;
                    advance = 2;
                    offset_shift = 6;
                    offset_mask = 0x3ff;
                    offset_base = 1;
                    break;
                }
                case 2:
                {
                    const size_t stored = tag >> 2;
                    length = stored > 60 ? LONG : stored + 4;
                    advance = 3;
                    offset_shift = 8;
                    offset_mask = 0xffff;
                    offset_base = MIN_COPY2_OFFSET;
                    break;
                }
                default:
                {
                    const bool is_copy3 = tag & 4;
                    const size_t header = is_copy3 ? 4 : 3;
                    literals = ((tag >> 3) & 3) + (is_copy3 ? 0 : 1);
                    literals_shift = 8 * header;
                    length = (tag >> 5) + 4;
                    advance = header + literals;
                    length_mask = is_copy3 ? 0x38 : 0;
                    offset_shift = is_copy3 ? 11 : 8;
                    offset_mask = is_copy3 ? 0x1fffff : 0xffff;
                    offset_base = is_copy3 ? MIN_COPY3_OFFSET : MIN_COPY2_OFFSET;
                    break;
                }
            }

            /// Only literals are that long: a copy with literals is at most seven bytes.
            const bool is_far = advance >= 8;
            is_long_literals[tag] = is_far;
            sizes[tag] = (is_far ? FAR : 8 * advance) | (advance << 8) | (literals << 16) | (length_mask << 24) | (literals_shift << 32) | (length << 56);
            offsets[tag] = offset_shift | (offset_mask << 8) | (offset_base << 32);
        }
    }
};

constexpr OperationTables operation_tables;

/// The control vectors that repeat the last `offset` bytes of a vector, for an offset below 16.
struct PatternMasks
{
    alignas(16) UInt8 masks[16][16];
    /// The first multiple of the offset that is at least 16: the offset to continue with after 16 bytes.
    UInt8 next_offset[16];

    constexpr PatternMasks()
        : masks{}, next_offset{}
    {
        for (size_t offset = 1; offset < 16; ++offset)
        {
            for (size_t i = 0; i < 16; ++i)
                masks[offset][i] = static_cast<UInt8>(16 - offset + i % offset);
            next_offset[offset] = static_cast<UInt8>((15 / offset + 1) * offset);
        }
    }
};

constexpr PatternMasks pattern_masks;

/// Writes 16 bytes at `op` that continue the sequence with the period `offset` (below 16) that ends at `op`.
/// It reads the 16 bytes before `op`, and not the `offset` bytes only: the bytes after `op` may be
/// the unused part of a recent copy, and to wait for it would be a waste.
ALWAYS_INLINE void writePattern16(UInt8 * op, size_t offset)
{
#if defined(__SSSE3__)
    _mm_storeu_si128(
        reinterpret_cast<__m128i *>(op),
        _mm_shuffle_epi8(
            _mm_loadu_si128(reinterpret_cast<const __m128i *>(op - 16)),
            _mm_load_si128(reinterpret_cast<const __m128i *>(pattern_masks.masks[offset]))));
#elif CH_SIMD_ARM
    vst1q_u8(
        reinterpret_cast<uint8_t *>(op),
        vqtbl1q_u8(
            vld1q_u8(reinterpret_cast<const uint8_t *>(op - 16)),
            vld1q_u8(reinterpret_cast<const uint8_t *>(pattern_masks.masks[offset]))));
#else
    /// Not `op[i - offset]`: `i - offset` wraps around while `i < offset`, which overflows the pointer.
    const UInt8 * pattern = op - offset;
    for (size_t i = 0; i < 16; ++i)
        op[i] = pattern[i];
#endif
}

/// Copies `length` bytes from `offset` bytes before `op`, exactly. The source may overlap the destination.
NO_INLINE void copyMatchExact(UInt8 * op, size_t offset, size_t length)
{
    const UInt8 * match = op - offset;
    if (offset >= length)
    {
        memcpy(op, match, length);
        return;
    }

    /// The part that is already written repeats, and every step doubles it.
    size_t done = 0;
    while (done < length)
    {
        const size_t step = std::min(offset + done, length - done);
        memcpy(op + done, match, step);
        done += step;
    }
}

/// The bytes of a length that does not fit into the first byte of an operation.
ALWAYS_INLINE size_t extraLength(UInt64 value, size_t bytes)
{
    return value & ((1ULL << (8 * bytes)) - 1);
}

/// Decodes operations one by one and checks every byte, while there are operations and less than
/// `enough_output` bytes are written. Returns false if the block is malformed.
NO_INLINE bool decodeCarefully(
    const UInt8 *& ip_, const UInt8 * const src_end, const UInt8 * const dst, UInt8 *& op_, const UInt8 * const dst_end, size_t & offset_, size_t enough_output)
{
    const UInt8 * ip = ip_;
    UInt8 * op = op_;
    size_t offset = offset_;

    while (ip < src_end && static_cast<size_t>(op - dst) < enough_output)
    {
        const UInt8 tag = *ip;
        size_t length = 0;
        size_t literals = 0;

        /// The operation is `header` bytes and then `bytes` bytes of a long length.
        size_t header = 0;
        size_t bytes = 0;
        bool is_copy = true;
        switch (tag & 3)
        {
            case 0:
            {
                const size_t stored = tag >> 3;
                header = 1;
                length = stored + 1;
                if (stored >= 29)
                {
                    bytes = stored - 28;
                    length = 30;
                }
                is_copy = tag & 4;
                break;
            }
            case 1:
            {
                header = 2;
                length = ((tag >> 2) & 15) + 4;
                if (length == 19)
                {
                    bytes = 1;
                    length = 18;
                }
                break;
            }
            case 2:
            {
                header = 3;
                const size_t stored = tag >> 2;
                length = stored + 4;
                if (stored > 60)
                {
                    bytes = stored - 60;
                    length = 64;
                }
                break;
            }
            default:
            {
                literals = (tag >> 3) & 3;
                if (!(tag & 4))
                {
                    header = 3;
                    literals += 1;
                    length = (tag >> 5) + 4;
                }
                else
                {
                    header = 4;
                    if (static_cast<size_t>(src_end - ip) < 2)
                        return false;
                    const size_t stored = (load16(ip) >> 5) & 63;
                    length = stored + 4;
                    if (stored > 60)
                    {
                        bytes = stored - 60;
                        length = 64;
                    }
                }
                break;
            }
        }

        if (static_cast<size_t>(src_end - ip) < header + bytes + literals)
            return false;

        /// The header as a little-endian number.
        UInt64 value = 0;
        for (size_t i = 0; i < header; ++i)
            value |= static_cast<UInt64>(ip[i]) << (8 * i);

        switch (tag & 3)
        {
            case 0:
                break;
            case 1:
                offset = ((value >> 6) & 0x3ff) + 1;
                break;
            case 2:
                offset = ((value >> 8) & 0xffff) + MIN_COPY2_OFFSET;
                break;
            default:
                if (!(tag & 4))
                    offset = ((value >> 8) & 0xffff) + MIN_COPY2_OFFSET;
                else
                    offset = ((value >> 11) & 0x1fffff) + MIN_COPY3_OFFSET;
                break;
        }
        ip += header;

        for (size_t i = 0; i < bytes; ++i)
            length += static_cast<size_t>(ip[i]) << (8 * i);
        ip += bytes;

        if (!is_copy)
        {
            if (length > static_cast<size_t>(src_end - ip) || length > static_cast<size_t>(dst_end - op))
                return false;
            memcpy(op, ip, length);
            op += length;
            ip += length;
            continue;
        }

        if (literals)
        {
            if (literals > static_cast<size_t>(dst_end - op))
                return false;
            memcpy(op, ip, literals);
            op += literals;
            ip += literals;
        }

        if (offset > static_cast<size_t>(op - dst) || length > static_cast<size_t>(dst_end - op))
            return false;
        copyMatchExact(op, offset, length);
        op += length;
    }

    ip_ = ip;
    op_ = op;
    offset_ = offset;
    return true;
}

/// Decodes an operation of any kind, whose eight bytes are `value`, with a branch for every kind.
/// It is for the fast loops: there are at least 40 bytes after `ip` and after `op`, and 16 bytes before `op`.
/// The lengths that do not fit into that are checked. Returns false if the block is malformed.
ALWAYS_INLINE bool decodeOperation(
    UInt64 value, const UInt8 *& ip, const UInt8 * const src_end, const UInt8 * const dst, UInt8 *& op, UInt8 * const dst_end, size_t & offset)
{
    /// A copy in steps of 32 bytes that ends up to here does not write after the end of the output.
    UInt8 * const op_wild_end = dst_end - 32;
    size_t length = 0;

    switch (value & 3)
    {
        case 0:
        {
            const size_t stored = (value >> 3) & 31;
            if (likely(stored < 29))
            {
                length = stored + 1;
                ip += 1;
                if (!(value & 4))
                {
                    /// Up to 29 literals.
                    copy16(op, ip);
                    copy16(op + 16, ip + 16);
                    op += length;
                    ip += length;
                    return true;
                }
            }
            else
            {
                const size_t bytes = stored - 28;
                length = 30 + extraLength(value >> 8, bytes);
                ip += 1 + bytes;
                if (!(value & 4))
                {
                    const size_t input_left = static_cast<size_t>(src_end - ip);
                    const size_t output_left = static_cast<size_t>(dst_end - op);
                    if (unlikely(length > input_left || length > output_left))
                        return false;

                    if (likely(length <= MAX_INLINE_LITERALS && length + 32 <= input_left && length + 32 <= output_left))
                    {
                        /// Most of the long runs of literals are not much longer than 30.
                        size_t done = 0;
                        do
                        {
                            copy16(op + done, ip + done);
                            copy16(op + done + 16, ip + done + 16);
                            done += 32;
                        } while (done < length);
                    }
                    else
                        memcpy(op, ip, length);

                    op += length;
                    ip += length;
                    return true;
                }
            }
            /// A repeat.
            break;
        }
        case 1:
        {
            length = ((value >> 2) & 15) + 4;
            offset = ((value >> 6) & 0x3ff) + 1;
            ip += 2;
            if (unlikely(length == 19))
            {
                length = 18 + ((value >> 16) & 0xff);
                ip += 1;
            }
            break;
        }
        case 2:
        {
            const size_t stored = (value >> 2) & 63;
            offset = ((value >> 8) & 0xffff) + MIN_COPY2_OFFSET;
            if (likely(stored <= 60))
            {
                length = stored + 4;
                ip += 3;
            }
            else
            {
                const size_t bytes = stored - 60;
                length = 64 + extraLength(value >> 24, bytes);
                ip += 3 + bytes;
            }
            break;
        }
        default:
        {
            size_t literals = (value >> 3) & 3;
            if (!(value & 4))
            {
                literals += 1;
                length = ((value >> 5) & 7) + 4;
                offset = ((value >> 8) & 0xffff) + MIN_COPY2_OFFSET;
                ip += 3;
            }
            else
            {
                const size_t stored = (value >> 5) & 63;
                offset = ((value >> 11) & 0x1fffff) + MIN_COPY3_OFFSET;
                if (likely(stored <= 60))
                {
                    length = stored + 4;
                    ip += 4;
                }
                else
                {
                    const size_t bytes = stored - 60;
                    length = 64 + extraLength(value >> 32, bytes);
                    ip += 4 + bytes;
                }
            }
            /// The copy that follows is at least four bytes and overwrites what is not literals here.
            copy4(op, ip);
            op += literals;
            ip += literals;
            break;
        }
    }

    /// A copy of `length` bytes from `offset` bytes back.
    if (unlikely(offset > static_cast<size_t>(op - dst)))
        return false;

    const UInt8 * match = op - offset;
    if (likely(offset >= 16))
    {
        copy16(op, match);
        copy16(op + 16, match + 16);
        if (likely(length <= 32))
        {
            op += length;
            return true;
        }

        if (unlikely(length > static_cast<size_t>(dst_end - op)))
            return false;
        UInt8 * const end = op + length;
        if (likely(end <= op_wild_end))
        {
            op += 32;
            match += 32;
            do
            {
                copy16(op, match);
                copy16(op + 16, match + 16);
                op += 32;
                match += 32;
            } while (op < end);
        }
        else
            copyMatchExact(op, offset, length);
        op = end;
    }
    else
    {
        if (unlikely(length > static_cast<size_t>(dst_end - op)))
            return false;
        UInt8 * const end = op + length;
        if (likely(end <= op_wild_end))
        {
            /// The first 16 bytes make an offset of at least 16 possible.
            writePattern16(op, offset);
            op += 16;
            match = op - pattern_masks.next_offset[offset];
            while (op < end)
            {
                copy16(op, match);
                copy16(op + 16, match + 16);
                op += 32;
                match += 32;
            }
        }
        else
            copyMatchExact(op, offset, length);
        op = end;
    }
    return true;
}

/// The loop with a branch for every kind of operation. It runs while the fast loops may,
/// and while enough of the operations are runs of seven and more literals. Returns false if the block is malformed.
NO_INLINE bool decodeWithBranches(
    const UInt8 *& ip_, const UInt8 * const src_end, const UInt8 * const dst, UInt8 *& op_, UInt8 * const dst_end, size_t & offset_)
{
    const UInt8 * ip = ip_;
    UInt8 * op = op_;
    size_t offset = offset_;

    const UInt8 * const ip_fast_end = src_end - DECODER_MARGIN;
    UInt8 * const op_fast_end = dst_end - DECODER_MARGIN;

    size_t window_left = DECODER_WINDOW;
    size_t window_long_literals = 0;

    while (ip <= ip_fast_end && op <= op_fast_end)
    {
        const UInt64 value = load64(ip);
        window_long_literals += operation_tables.is_long_literals[value & 0xff];

        if (unlikely(!decodeOperation(value, ip, src_end, dst, op, dst_end, offset)))
            return false;

        --window_left;
        if (unlikely(window_left == 0))
        {
            if (window_long_literals * DECODER_WINDOW_PER_LONG_LITERALS < DECODER_WINDOW)
                break;
            window_left = DECODER_WINDOW;
            window_long_literals = 0;
        }
    }

    ip_ = ip;
    op_ = op;
    offset_ = offset;
    return true;
}

/// The loop without a branch on the kind of an operation. It runs while the fast loops may, and gives way
/// to `decodeWithBranches` for the parts of the block where that one is faster.
/// Returns false if the block is malformed.
///
/// The place in the block, the place in the output and the offset are copies here, and it matters.
/// A variable that is passed by reference to a function that is not inlined lives in memory, and a loop
/// with such variables stores each of them after every operation and reads some of them back.
NO_INLINE bool decodeWithTables(
    const UInt8 *& ip_, const UInt8 * const src_end, const UInt8 * const dst, UInt8 *& op_, UInt8 * const dst_end, size_t & offset_)
{
    if (static_cast<size_t>(src_end - ip_) < DECODER_MARGIN || static_cast<size_t>(dst_end - op_) < DECODER_MARGIN)
        return true;

    const UInt8 * ip = ip_;
    UInt8 * op = op_;
    size_t offset = offset_;

    const UInt8 * const ip_fast_end = src_end - DECODER_MARGIN;
    UInt8 * const op_fast_end = dst_end - DECODER_MARGIN;
    /// An offset is checked as `offset - 16 <= op - (dst + 16)`: it is false for a short offset as well.
    const UInt8 * const dst_history = dst + DECODER_HISTORY;

    const char * const sizes_table = reinterpret_cast<const char *>(operation_tables.sizes);
    const char * const offsets_table = reinterpret_cast<const char *>(operation_tables.offsets);
    constexpr size_t entry_shift = 3;

    /// The operation at `ip`: its eight bytes, and its value from the table of sizes.
    /// The loop keeps nothing else about it between the operations: every value that lives that long takes
    /// a register for the whole loop, and x86-64 has few of them.
    UInt64 value = 0;
    UInt64 sizes = 0;

    /// The short operations since the choice of the loop, and the runs of seven and more literals.
    size_t window_operations = 0;
    size_t window_long_literals = 0;

    /// The place of an operation in the tables, by its eight bytes.
    auto table_entry = [](UInt64 operation) ALWAYS_INLINE { return (operation & 0xff) << entry_shift; };

    auto load_operation = [&]() ALWAYS_INLINE
    {
        /// The first byte is read on its own, so that the load from the table does not wait for the eight bytes.
        sizes = unalignedLoad<UInt64>(sizes_table + table_entry(*ip));
        value = load64(ip);
    };

    /// Decodes an operation of up to 32 bytes that has its length in the first byte.
    /// Otherwise (and if the offset is wrong) returns false and changes nothing.
    /// It has no branches on the kind of the operation.
    auto decode_short = [&]() ALWAYS_INLINE
    {
        /// The next operation is loaded first, before this one is done. The loop is as fast as the chain
        /// from one operation to the next, and a processor runs the earlier instructions first
        /// when many of them are ready at once: these loads must not wait for the loads and stores of the copy.
        UInt64 next_sizes = unalignedLoad<UInt64>(sizes_table + table_entry(value >> (sizes & 63)));
        /// The size of the operation is the same shift in bytes: one bit field, without the carry of a byte.
        const UInt8 * next_ip = ip + ((sizes >> 3) & 7);
        UInt64 next_value = load64(next_ip);
        KEEP_HERE(next_sizes);
        KEEP_HERE(next_value);

        const size_t length = (sizes >> 56) + ((value >> 5) & ((sizes >> 24) & 0xff));
        if (unlikely(length > 32))
            return false;

        if (unlikely(sizes & OperationTables::FAR))
        {
            /// Seven and more literals: the next operation is after them. What is loaded above is not it.
            ++window_long_literals;
            if (unlikely(window_long_literals >= DECODER_LONG_LITERALS_LIMIT))
                return false;
            next_ip = ip + ((sizes >> 8) & 0xff);
            next_value = load64(next_ip);
            next_sizes = unalignedLoad<UInt64>(sizes_table + table_entry(next_value));
        }

        const UInt64 offset_info = unalignedLoad<UInt64>(offsets_table + table_entry(value));
        const size_t literals = (sizes >> 16) & 0xff;
        const bool is_literal = (value & 7) == 0;

        const size_t offset_mask = (offset_info >> 8) & 0x1fffff;
        const size_t new_offset = ((value >> (offset_info & 63)) & offset_mask) + (offset_info >> 32);
        const size_t copy_offset = offset_mask ? new_offset : offset;
        /// Literals pass the check of the offset: the table has an offset for them that is always possible here.
        /// (The check does not ask whether these are literals: it would be a branch that is hard to predict.)
        const size_t checked_offset = is_literal ? new_offset : copy_offset;

        /// The literals before a copy: at most four, they are in the eight bytes, and the copy overwrites the rest.
        /// (For an operation without them, these are four bytes that are overwritten as a whole.)
        store32(op, static_cast<UInt32>(value >> ((sizes >> 32) & 63)));
        UInt8 * const copy_op = op + literals;

        /// An offset below `DECODER_HISTORY` wraps around here and takes the other branch, as a wrong one does.
        if (likely(subtractWithWraparound(checked_offset, DECODER_HISTORY) <= static_cast<size_t>(copy_op - dst_history)))
        {
            /// Literals and a copy are the same here: up to 32 bytes from one place or from another.
            const UInt8 * source = is_literal ? ip + 1 : copy_op - copy_offset;
            copy16(copy_op, source);
            copy16(copy_op + 16, source + 16);
        }
        else
        {
            /// A copy from less than 16 bytes back. (Or the offset is wrong: the code for any operation tells.)
            if (unlikely(copy_offset > static_cast<size_t>(copy_op - dst)))
                return false;
            writePattern16(copy_op, copy_offset);
            copy16(copy_op + 16, copy_op + 16 - pattern_masks.next_offset[copy_offset]);
        }

        offset = copy_offset;
        op = copy_op + length;
        ip = next_ip;
        sizes = next_sizes;
        value = next_value;
        return true;
    };

    load_operation();

    while (ip <= ip_fast_end && op <= op_fast_end)
    {
        /// The margins are enough for two short operations, or for a short one and one of any kind.
        if (likely(decode_short()) && likely(decode_short())) /// NOLINT(misc-redundant-expression): two operations
        {
            window_operations += 2;
            continue;
        }

        /// The operation is not a short one, or the limit of the runs of literals is reached.
        /// Of the long ones, only literals count for the choice (30 and more of them here).
        window_long_literals += (value & 7) == 0;
        if (window_long_literals >= DECODER_LONG_LITERALS_LIMIT)
        {
            const bool use_branches = window_operations < DECODER_LONG_LITERALS_LIMIT * DECODER_SHORT_PER_LONG_LITERALS;
            window_operations = 0;
            window_long_literals = 0;

            if (use_branches)
            {
                /// The other loop gets the variables of the caller, and not the ones of this loop.
                ip_ = ip;
                op_ = op;
                offset_ = offset;
                if (!decodeWithBranches(ip_, src_end, dst, op_, dst_end, offset_))
                    return false;
                ip = ip_;
                op = op_;
                offset = offset_;

                if (ip <= ip_fast_end)
                    load_operation();
                continue;
            }
        }

        if (unlikely(!decodeOperation(value, ip, src_end, dst, op, dst_end, offset)))
            return false;

        if (ip <= ip_fast_end)
            load_operation();
    }

    ip_ = ip;
    op_ = op;
    offset_ = offset;
    return true;
}

}


/// --- The scratch memory ---

namespace
{

constexpr size_t SCRATCH_ALIGNMENT = 64;

/// A part gets somewhat more memory than it is asked for, so that blocks of nearly the same size do not make it grow
/// again and again: the size is rounded up to one of four steps between two powers of two, which is how the allocator
/// rounds the sizes anyway.
size_t scratchCapacityFor(size_t size)
{
    constexpr size_t page = 4096;
    const size_t step = std::max(std::bit_ceil(size) / 8, page);
    return (size + step - 1) & ~(step - 1);
}

/// The memory is from `Allocator`, as the memory of the other buffers of ClickHouse: the memory limit applies to it,
/// and an allocation over the limit throws (the memory from `operator new` is counted but not refused).
/// The memory tracker counts exactly the capacity.
using ScratchAllocator = Allocator<false>;

void freeScratch(UInt8 * data, size_t capacity)
{
    /// The memory goes back to the allocator as the allocator gave it.
    ASAN_UNPOISON_MEMORY_REGION(data, capacity);
    ScratchAllocator().free(data, capacity);
}

}

void Scratch::release(Buffer & buffer)
{
    if (!buffer.data)
        return;
    allocated_bytes -= buffer.capacity;
    freeScratch(std::exchange(buffer.data, nullptr), std::exchange(buffer.capacity, 0));
}

void Scratch::shrinkTo(size_t max_bytes)
{
    while (allocated_bytes > max_bytes)
    {
        Buffer * largest = &parts[0];
        for (auto & part : parts)
            if (part.capacity > largest->capacity)
                largest = &part;
        release(*largest);
    }
}

UInt8 * Scratch::get(Part part, size_t size)
{
    Buffer & buffer = parts[part];
    if (size > buffer.capacity)
    {
        /// The content is not kept, so the old memory is freed first: the two are not held at the same time.
        release(buffer);
        const size_t capacity = scratchCapacityFor(size);
        buffer.data = static_cast<UInt8 *>(ScratchAllocator().alloc(capacity, SCRATCH_ALIGNMENT));
        buffer.capacity = capacity;
        allocated_bytes += capacity;
    }

    /// For the sanitizers the memory is like new memory of exactly `size` bytes: a read of what an earlier call left
    /// and an access past the size that was asked for are found as they would be with an allocation for every call.
    ASAN_UNPOISON_MEMORY_REGION(buffer.data, size);
    ASAN_POISON_MEMORY_REGION(buffer.data + size, buffer.capacity - size);
    __msan_poison(buffer.data, buffer.capacity);
    return buffer.data;
}


bool needsScratchToCompress(size_t size, int level)
{
    /// See `compress` and `encodeOperations`.
    return size >= MIN_COMPRESSIBLE_SIZE && (level >= 2 || size > MAX_SMALL_SIZE);
}

size_t compress(const UInt8 * src, size_t size, UInt8 * dst, int level, Scratch & scratch)
{
    dst[0] = 0;
    if (size == 0)
        return 1;

    /// The levels from this one write SIMD blocks. (The encoder of the SIMD blocks also has levels
    /// for its tests, which are above the valid ones.)
    constexpr int MIN_SIMD_LEVEL = 4;
    if (size >= MIN_COMPRESSIBLE_SIZE && level >= MIN_SIMD_LEVEL)
    {
        const size_t block = SIMDBlock::compress(src, size, dst, level, scratch);
        if (block != 0)
            return block;
    }
    else if (size >= MIN_COMPRESSIBLE_SIZE)
    {
        /// The size of the data as a varint.
        size_t header = 1;
        size_t value = size;
        while (value >= 0x80)
        {
            dst[header] = static_cast<UInt8>(value | 0x80);
            ++header;
            value >>= 7;
        }
        dst[header] = static_cast<UInt8>(value);
        ++header;

        const size_t operations = encodeOperations(dst + header, src, size, level, scratch);
        if (operations != 0 && header + operations <= size + 2)
            return header + operations;
    }

    /// The data as is.
    dst[1] = 0;
    memcpy(dst + 2, src, size);
    return size + 2;
}


namespace
{

/// Reads the header of a block, which follows its first byte: the size of the data in the lower 24 bits and the type
/// of the block above them, as a varint of at most 10 bytes, which does not have to be the shortest one.
/// Returns false if the varint does not end in the block or is too long.
ALWAYS_INLINE bool readBlockHeader(const UInt8 *& ip, const UInt8 * src_end, UInt64 & header)
{
    header = 0;
    for (UInt32 shift = 0;; shift += 7)
    {
        if (ip == src_end)
            return false;
        const UInt8 byte = *ip;
        ++ip;
        /// The tenth byte has one bit.
        if (shift == 63 && byte > 1)
            return false;
        header |= static_cast<UInt64>(byte & 0x7f) << shift;
        if (byte < 0x80)
            return true;
    }
}

/// A block whose header has a block type: `header` is the varint of the header, which ends at `flags`.
/// It is out of line so that the decoder of the classic blocks stays as it is.
NO_INLINE bool decompressWithBlockType(
    UInt64 header, const UInt8 * flags, const UInt8 * src_end, size_t src_size, UInt8 * dst, size_t dst_size, Scratch & scratch)
{
    /// The varint fits in 32 bits, the only block type with entropy coding is 1,
    /// and such a block (without its first byte) is at least `MIN_SAVING` bytes smaller than the data.
    const size_t size = header & 0xFFFFFF;
    if (flags == src_end
        || header > 0xFFFFFFFF
        || (header >> 24) != SIMDBlock::BLOCK_TYPE
        || size > MAX_BLOCK_SIZE
        || size != dst_size
        || src_size - 1 + SIMDBlock::MIN_SAVING > size)
        return false;
    return SIMDBlock::decompress(flags, static_cast<size_t>(src_end - flags), dst, dst_size, scratch);
}

}


bool decompress(const UInt8 * src, size_t src_size, UInt8 * const dst, const size_t dst_size, Scratch & scratch)
{
    if (src_size == 0 || src[0] != 0)
        return false;
    if (src_size == 1)
        return dst_size == 0;

    const UInt8 * ip = src + 1;
    const UInt8 * const src_end = src + src_size;

    UInt64 header = 0;
    if (!readBlockHeader(ip, src_end, header))
        return false;

    /// Only this path takes memory from the scratch: see `needsScratchToDecompress`.
    if (unlikely(header >= (1 << 24)))
        return decompressWithBlockType(header, ip, src_end, src_size, dst, dst_size, scratch);

    const size_t size = header;
    if (ip == src_end)
        return false;

    if (size == 0)
    {
        /// The data as is.
        if (static_cast<size_t>(src_end - ip) != dst_size)
            return false;
        memcpy(dst, ip, dst_size);
        return true;
    }

    if (size != dst_size || size > MAX_BLOCK_SIZE || size < static_cast<size_t>(src_end - ip))
        return false;

    UInt8 * op = dst;
    UInt8 * const dst_end = dst + dst_size;
    /// The offset of the previous copy, for a repeat.
    size_t offset = 1;

    /// The start of the block: the fast loops need some output before them.
    if (!decodeCarefully(ip, src_end, dst, op, dst_end, offset, DECODER_HISTORY))
        return false;

    if (!decodeWithTables(ip, src_end, dst, op, dst_end, offset))
        return false;

    /// The end of the block.
    if (!decodeCarefully(ip, src_end, dst, op, dst_end, offset, MAX_BLOCK_SIZE + 1))
        return false;

    return op == dst_end;
}


bool needsScratchToDecompress(const UInt8 * src, size_t src_size)
{
    if (src_size < 2 || src[0] != 0)
        return false;

    const UInt8 * ip = src + 1;
    UInt64 header = 0;
    return readBlockHeader(ip, src + src_size, header) && header >= (1 << 24);
}

}
