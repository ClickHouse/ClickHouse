/** The search of this encoder (several positions of the data are looked up from one load of eight bytes,
  * the step grows with the distance from the last match, the position two bytes before the end of a match
  * is put into the table) is derived from the first level of the encoders of MinLZ in `MinLZ.cpp`,
  * which are derived from the `minlz` crate, the implementation of MinLZ in Rust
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
  * The table of positions, the emission of the LZ4 format and the handling of the end of the data
  * were written for ClickHouse.
  */

#include <Compression/LZ4_compress_faster.h>

#include <base/defines.h>
#include <base/sanitizer_defs.h>
#include <base/simd.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>


namespace LZ4
{

namespace
{

/// The format: a match is at least 4 bytes, its offset is 1..65535; the last match of a block starts
/// at least 12 bytes before the end of the data, and the last 5 bytes of the data are literals.
constexpr size_t MIN_MATCH = 4;
constexpr size_t MAX_OFFSET = 65535;
constexpr size_t LAST_LITERALS = 5;
constexpr size_t MATCH_START_MARGIN = 12;

/// The smallest table: 256 values.
constexpr UInt32 MIN_TABLE_BITS = 8;

/// The main loop looks up at most four positions in one step.
constexpr size_t MAX_STEP_POSITIONS = 4;

/// A step of the main loop does not start after this distance from the start of the window:
/// the positions that it puts into the table fit into 16 bits.
constexpr size_t MAX_POSITION_IN_WINDOW = MAX_OFFSET - (MAX_STEP_POSITIONS - 1);

/// The main loop stops this many bytes before the end of the data. A match that it finds has its four bytes
/// and the eight bytes of the first comparison before the last literals, and 16 bytes can be read
/// from every literal before the match.
constexpr size_t MAIN_LOOP_MARGIN = LAST_LITERALS + 8 + MIN_MATCH + (MAX_STEP_POSITIONS - 1);

/// The literals up to this number have their length in the token.
constexpr size_t MAX_LITERALS_IN_TOKEN = 14;

/** The parameters. They were chosen by measurements on one machine (Graviton 4: 64 KiB of L1D).
  * On a Xeon 8488C (48 KiB of L1D) and on an EPYC 7R13 (32 KiB of L1D) the result was measured.
  */

/// The table has at most `2^TABLE_BITS` values of two bytes: 16 KiB on the stack.
/// 12 is faster and compresses worse; 14 compresses better and does not fit into L1D together with the data.
/// On Graviton 4, with 12, 13 and 14: the size is 0.939, 0.910 and 0.895 of what the lz4 library makes,
/// and the speed is 1.25, 1.22 and 1.18 of the speed of the library (geometric means over five tables).
constexpr UInt32 TABLE_BITS = 13;

/// For the data that needs less than the whole table: the table has `2^TABLE_EXTRA_BITS` times more
/// values than the data has bytes (rounded up to a power of two).
constexpr UInt32 TABLE_EXTRA_BITS = 1;

/// The distance from the start of the window to the current position after the window has been moved.
/// The table is rewritten once in `65535 - WINDOW_KEEP` bytes,
/// and a match is found not farther than this distance at the worst.
constexpr size_t WINDOW_KEEP = 49152;

/// The step grows by one for every `2^SKIP_LOG` bytes without a match.
constexpr UInt32 SKIP_LOG = 7;

/// In the data smaller than this, every position is looked up: there are few long matches in it.
constexpr size_t DENSE_LIMIT = 65536;

/** A match of at most `SHORT_MATCH_MAX_LENGTH` bytes that is found more than `SHORT_MATCH_MIN_DISTANCE` bytes
  * after the end of the previous match that was found (taken or not) is not taken.
  * Such a match saves at most two bytes (a token and an offset cost three), but it is one more sequence to decode,
  * which costs more than copying five bytes of literals.
  * In data that is almost incompressible (for example, hexadecimal digits of hashes: 16 values of a byte),
  * matches of five bytes occur by chance and rarely: with them the data was only 0.47% smaller than without them,
  * had 3.8 times more sequences than with the lz4 library, and was decoded 1.9 times slower by the library
  * (`tests/performance/map_contains_like_subcolumn.xml` was 17% slower, and a query that read such a column
  * was 13% slower with both decoders, measured on aarch64).
  * In data where short matches are what there is (for example, numbers of four bytes stored in eight), they follow
  * each other closely, and every one of them is taken: if the distance were counted from the last match that was taken,
  * one long distance would make every next short match not taken, and such data was 7% larger.
  * On the columns of `hits` the size did not change by more than 0.001%, and the speed did not change.
  */
constexpr size_t SHORT_MATCH_MAX_LENGTH = 5;
constexpr size_t SHORT_MATCH_MIN_DISTANCE = 512;

ALWAYS_INLINE UInt32 load32(const UInt8 * p) { return unalignedLoadLittleEndian<UInt32>(p); }
ALWAYS_INLINE UInt64 load64(const UInt8 * p) { return unalignedLoadLittleEndian<UInt64>(p); }
ALWAYS_INLINE void store16(UInt8 * p, size_t value) { unalignedStoreLittleEndian<UInt16>(p, static_cast<UInt16>(value)); }

#if defined(ADDRESS_SANITIZER) || defined(MEMORY_SANITIZER)
/// Through a vector register: a sanitizer replaces a `memcpy` from memory to memory with a call into its runtime.
ALWAYS_INLINE void copy16(UInt8 * dst, const UInt8 * src)
{
    UInt8x16 block;
    SIMD::load(block, src);
    SIMD::store(dst, block);
}
#else
ALWAYS_INLINE void copy16(UInt8 * dst, const UInt8 * src) { memcpy(dst, src, 16); }
#endif

/// The hash of the lowest five bytes of `value`: the highest `64 - shift` bits of the product.
/// The multiplication wraps around on purpose.
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW size_t hashOf(UInt64 value, UInt32 shift)
{
    return ((value << 24) * 889523592379ULL) >> shift;
}

/// The part of a length that did not fit into four bits of the token.
ALWAYS_INLINE UInt8 * emitLength(UInt8 * d, size_t length)
{
    while (length >= 255)
    {
        *d = 255;
        ++d;
        length -= 255;
    }
    *d = static_cast<UInt8>(length);
    ++d;
    return d;
}

/// A sequence, without writing anything after it and without reading anything after the literals.
ALWAYS_INLINE UInt8 * emitSequence(UInt8 * d, const UInt8 * literals, size_t literals_size, size_t offset, size_t match_length)
{
    const size_t match_code = match_length - MIN_MATCH;
    *d = static_cast<UInt8>((std::min<size_t>(literals_size, 15) << 4) | std::min<size_t>(match_code, 15));
    ++d;
    if (literals_size >= 15)
        d = emitLength(d, literals_size - 15);
    memcpy(d, literals, literals_size);
    d += literals_size;
    store16(d, offset);
    d += 2;
    if (match_code >= 15)
        d = emitLength(d, match_code - 15);
    return d;
}

/// The last sequence of a block: only literals.
ALWAYS_INLINE UInt8 * emitLastLiterals(UInt8 * d, const UInt8 * literals, size_t literals_size)
{
    *d = static_cast<UInt8>(std::min<size_t>(literals_size, 15) << 4);
    ++d;
    if (literals_size >= 15)
        d = emitLength(d, literals_size - 15);
    if (literals_size)
        memcpy(d, literals, literals_size);
    return d + literals_size;
}

/** Returns the candidate `base + index`, where `index` is a value of the hash table, for the match at `position`.
  * If it is at the offset of the last match, the result is calculated from `position` and does not depend on `index`.
  *
  * On numbers of a fixed width every match has the same offset, and the table gives exactly the address
  * `position - last_offset`. But the table gives it late: after the hash and the load from the table, and then
  * the load of the candidate and the comparison tell where the match ends, which is where the next position is.
  * On such data this chain from one match to the next one is what the time is spent on. `position - last_offset`
  * is known at once, and the comparison with `index` is only a branch, which the processor predicts.
  *
  * The first empty `asm` hides from the compiler that the result is the candidate (knowing that the two are equal
  * in the branch, it is free to use the one from the table there). The second one keeps the branch a branch:
  * a conditional move would wait for `index`. The comparison is on the values of the table and not on the addresses,
  * so that the address of the candidate is not needed before it is known that there is a match (it is three more
  * instructions in every step otherwise). MSan checks everything that is given to an `asm`, so it is not done under MSan.
  *
  * The result is the same address in both cases, so the output of the compressor does not depend on this.
  *
  * The offset of the last match can be larger than the distance from the start of the window to `position`:
  * the window has been moved since that match. The subtraction below wraps around then, on purpose: the result
  * is larger than every value of the table, so the candidate is the one of the table, and it is in the window.
  *
  * Measured on columns of sequential and of monotonic `UInt64` (the data of `tests/performance/codecs_int_insert.xml`):
  * the compressor is 1.43 and 1.52 times faster on Graviton 4, 1.41 and 1.42 times on a Xeon 8488C,
  * and 1.19 and 1.16 times on an EPYC 7R13. Five tables are 0.3 to 0.9% slower with it on Graviton 4;
  * on the Xeon they are from 0.8% slower to 1.5% faster, and on the EPYC from 0.2% slower to 3.8% faster.
  * The candidate of the first position of a step is used as the table gives it: with it included,
  * nothing was faster, and the tables were up to 1% slower.
  */
ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW const UInt8 * candidateOfMatch(
    const UInt8 * base, size_t index, const UInt8 * position, size_t last_offset)
{
#if !defined(MEMORY_SANITIZER)
    const UInt8 * independent = position - last_offset;
    __asm__("" : "+r"(independent));
    /// Otherwise the result is checked for null where a step ends, and a step without a match gets longer.
    __builtin_assume(independent != nullptr);
    if (index == static_cast<size_t>(position - base) - last_offset)
    {
        __asm__ volatile("");
        return independent;
    }
#else
    static_cast<void>(position);
    static_cast<void>(last_offset);
#endif
    return base + index;
}

/// The first position at or after `ip` where the data differs from the data at `candidate`, but at most `limit`.
ALWAYS_INLINE const UInt8 * extendMatch(const UInt8 * ip, const UInt8 * candidate, const UInt8 * limit)
{
    while (ip + 8 <= limit)
    {
        const UInt64 diff = load64(ip) ^ load64(candidate);
        if (diff)
            return ip + (static_cast<size_t>(std::countr_zero(diff)) >> 3);
        ip += 8;
        candidate += 8;
    }
    while (ip < limit && *ip == *candidate)
    {
        ++ip;
        ++candidate;
    }
    return ip;
}

/// The start of the window moves `delta` bytes forward. The positions before the new start become the new start:
/// it is a position before the current one, and an offset reaches it.
ALWAYS_INLINE void moveWindow(UInt16 * table, size_t table_size, size_t delta)
{
    const UInt16 decrease = static_cast<UInt16>(std::min<size_t>(delta, MAX_OFFSET));
    for (size_t i = 0; i < table_size; ++i)
    {
        const UInt16 value = table[i];
        table[i] = static_cast<UInt16>(value - std::min(value, decrease));
    }
}

/** One hash table of the positions of sequences of five bytes.
  *
  * Five bytes, as in the `lz4` library, and not six, as in the encoder of MinLZ that this search is derived from.
  * With six bytes the search is faster (on five tables: 1.32 times the speed of the library instead of 1.22
  * on Graviton 4, 1.20 instead of 1.11 on a Xeon 8488C, 1.13 instead of 1.06 on an EPYC 7R13),
  * and the tables are only 1.5% larger. But a match of exactly five bytes is then never found,
  * and there are columns that have no other matches: with numbers of four bytes stored in eight the data was
  * 1.27 times larger than with the library, strings of five digits were not compressed at all, and of the columns
  * of the five tables, fifteen were more than 3% larger than with the library (the worst one: 1.19 times).
  * With five bytes it is four columns, and the worst one is 1.05 times.
  *
  * A value of the table is 16 bits: the distance from the start of a window to the position.
  * The window starts at most 65535 bytes before the current position, and every position of the table is before
  * the current one, so every value is a position that an offset can reach. There is nothing to check,
  * and nothing to calculate between the load from the table and the load of the candidate: this is the chain
  * of dependencies that limits the speed when a match follows a match (and when the matches have the same offset
  * one after another, even the table is taken out of this chain: see `candidateOfMatch`).
  * When the current position gets too far from the start of the window, the window is moved, and every value
  * of the table is decreased. An empty value is the start of the window, which is as good a candidate as any other.
  *
  * Three positions are looked up from one load of eight bytes, and the fourth one is skipped. Only the first step
  * after a match looks up the fourth position as well: the skipped positions are then the ones whose distance
  * from the end of the last match is a multiple of four (measured to compress better than the other three choices).
  * With `dense`, every position is looked up: this is for small data, where short matches are most of what there is.
  *
  * The table has only the latest position of every hash. In a run of equal bytes all the positions have the same hash,
  * so two things are done to keep the positions that are worth more than the latest one:
  * - a step puts several positions into the table before it checks them, and the position where the match starts
  *   is not replaced by the next one;
  * - after a match, the position that follows the previous occurrence of the bytes at its last byte is tried
  *   before the table is asked about the position at its end: if eight bytes agree, it is the next match.
  *   On periodic data (for example, the output of `T64`) the table alone gives a position inside a run, a few bytes
  *   away from the one that continues the period, and the matches come out short, one after another. Without this,
  *   such data was up to 1.4 times larger than what the `lz4` library makes of it (it does the same since 1.11.0).
  *
  * The main loop stops `MAIN_LOOP_MARGIN` bytes before the end, so it has no checks of the end of the data
  * except in the comparison of long matches. The last positions are looked up one by one.
  */
template <bool dense>
NO_INLINE size_t compressImpl(const UInt8 * const src, const size_t size, UInt8 * const dst, const UInt32 table_bits)
{
    static_assert(TABLE_BITS >= MIN_TABLE_BITS && TABLE_BITS <= 14, "The table is on the stack: at most 32 KiB");
    static_assert(WINDOW_KEEP >= 1 && WINDOW_KEEP <= MAX_OFFSET - 64);
    const UInt32 shift = 64 - table_bits;
    const size_t table_size = size_t(1) << table_bits;
    UInt16 table[size_t(1) << TABLE_BITS];
    memset(table, 0, table_size * sizeof(UInt16));
    auto hash = [shift](UInt64 value) ALWAYS_INLINE { return hashOf(value, shift); };

    const UInt8 * const src_end = src + size;
    const UInt8 * const match_limit = src_end - LAST_LITERALS;
    /// The last position where a match may start.
    const UInt8 * const last_start = src_end - MATCH_START_MARGIN;
    /// The last position where a step of the main loop may start.
    const UInt8 * const main_limit = size > MAIN_LOOP_MARGIN ? src_end - MAIN_LOOP_MARGIN : src;

    /// The start of the window.
    const UInt8 * base = src;
    const UInt8 * window_limit = std::min(main_limit, base + MAX_POSITION_IN_WINDOW);
    /// The start of the literals that are not written yet.
    const UInt8 * anchor = src;
    /// The end of the last short match that was not taken.
    const UInt8 * skipped_match_end = src;
    const UInt8 * ip = src + 1;
    UInt8 * d = dst;
    /// The offset of the last match. With zero, no value of the table is at this offset.
    size_t last_offset = 0;

    while (true)
    {
        if (unlikely(ip > window_limit))
        {
            if (ip > main_limit)
                break;
            const UInt8 * const new_base = ip - WINDOW_KEEP;
            moveWindow(table, table_size, static_cast<size_t>(new_base - base));
            base = new_base;
            window_limit = std::min(main_limit, base + MAX_POSITION_IN_WINDOW);
        }

        const UInt64 value = load64(ip);
        const UInt32 position = static_cast<UInt32>(ip - base);
        const size_t hash0 = hash(value);
        const size_t hash1 = hash(value >> 8);
        const size_t index0 = table[hash0];
        const size_t index1 = table[hash1];
        /// In this order: if the hashes are equal, the first position stays in the table.
        table[hash1] = static_cast<UInt16>(position + 1);
        table[hash0] = static_cast<UInt16>(position);

        const UInt8 * candidate = nullptr;
        if (static_cast<UInt32>(value) == load32(base + index0))
        {
            candidate = base + index0;
        }
        else
        {
            const size_t hash2 = hash(value >> 16);
            const size_t index2 = table[hash2];
            table[hash2] = static_cast<UInt16>(position + 2);
            if (static_cast<UInt32>(value >> 8) == load32(base + index1))
            {
                /// Once more, in case the third position has the same hash.
                table[hash1] = static_cast<UInt16>(position + 1);
                candidate = candidateOfMatch(base, index1, ip + 1, last_offset);
                ip += 1;
            }
            else if (static_cast<UInt32>(value >> 16) == load32(base + index2))
            {
                candidate = candidateOfMatch(base, index2, ip + 2, last_offset);
                ip += 2;
            }
            else if (dense || ip == anchor)
            {
                /// The fourth position: of every step if `dense`, of the first step after a match otherwise.
                /// The eight bytes that are loaded have only five bytes of it.
                const UInt64 value3 = value >> 24;
                const size_t hash3 = hash(value3);
                const size_t index3 = table[hash3];
                table[hash3] = static_cast<UInt16>(position + 3);
                if (static_cast<UInt32>(value3) == load32(base + index3))
                {
                    candidate = candidateOfMatch(base, index3, ip + 3, last_offset);
                    ip += 3;
                }
            }
        }

        if (!candidate)
        {
            /// After the first step that follows a match, one position is skipped as after any other step.
            ip += 4 + (!dense && ip == anchor) + (static_cast<size_t>(ip - anchor) >> SKIP_LOG);
            continue;
        }

        /// The match, and the matches that follow it without literals.
        while (true)
        {
            /// The end of the match. The first eight bytes after the four that are known to be equal
            /// are inside the data because of `main_limit`.
            const UInt8 * end = nullptr;
            const UInt64 diff = load64(ip + MIN_MATCH) ^ load64(candidate + MIN_MATCH);
            if (likely(diff != 0))
                end = ip + MIN_MATCH + (static_cast<size_t>(std::countr_zero(diff)) >> 3);
            else
                end = extendMatch(ip + MIN_MATCH + 8, candidate + MIN_MATCH + 8, match_limit);

            const size_t offset = static_cast<size_t>(ip - candidate);
            last_offset = offset;

            /// The number of the literals if the match is not extended backwards. It is known before the candidate
            /// is loaded, so the branch on it is resolved early.
            const size_t max_literals = static_cast<size_t>(ip - anchor);
            if (likely(max_literals <= MAX_LITERALS_IN_TOKEN))
            {
                /// How many bytes before the match are equal as well. A loop by bytes: the comparison of eight bytes
                /// at once, without a branch, was measured to be slower.
                size_t back = 0;
                while (back < max_literals && candidate - back > src && *(ip - back - 1) == *(candidate - back - 1))
                    ++back;

                const size_t literals_size = max_literals - back;
                const size_t match_code = static_cast<size_t>(end - ip) + back - MIN_MATCH;
                *d = static_cast<UInt8>((literals_size << 4) | std::min<size_t>(match_code, 15));
                /// 16 bytes instead of `literals_size`: they are inside the data because of `main_limit`.
                copy16(d + 1, anchor);
                d += 1 + literals_size;
                store16(d, offset);
                d += 2;
                if (unlikely(match_code >= 15))
                    d = emitLength(d, match_code - 15);
            }
            else
            {
                const UInt8 * start = ip;
                const UInt8 * match = candidate;
                while (start > anchor && match > src && start[-1] == match[-1])
                {
                    --start;
                    --match;
                }

                /// The match is not taken, and the search continues after it. Every position in the table is before `end`:
                /// the positions of the step are at most three bytes after its start, which is not after `ip`,
                /// and the match is at least four bytes long.
                if (unlikely(static_cast<size_t>(end - start) <= SHORT_MATCH_MAX_LENGTH
                    && static_cast<size_t>(start - std::max(anchor, skipped_match_end)) > SHORT_MATCH_MIN_DISTANCE))
                {
                    skipped_match_end = end;
                    ip = end;
                    break;
                }

                const size_t literals_size = static_cast<size_t>(start - anchor);
                const size_t match_code = static_cast<size_t>(end - start) - MIN_MATCH;
                *d = static_cast<UInt8>((std::min<size_t>(literals_size, 15) << 4) | std::min<size_t>(match_code, 15));
                ++d;
                if (literals_size >= 15)
                    d = emitLength(d, literals_size - 15);
                /// Pieces of 16 bytes: the last one ends less than 16 bytes after the literals,
                /// which is inside the data because of `main_limit`.
                copy16(d, anchor);
                copy16(d + 16, anchor + 16);
                if (unlikely(literals_size > 32))
                {
                    size_t copied = 32;
                    do
                    {
                        copy16(d + copied, anchor + copied);
                        copied += 16;
                    } while (copied < literals_size);
                }
                d += literals_size;
                store16(d, offset);
                d += 2;
                if (unlikely(match_code >= 15))
                    d = emitLength(d, match_code - 15);
            }

            ip = end;
            anchor = end;
            if (unlikely(ip > window_limit))
                break;

            const UInt32 end_position = static_cast<UInt32>(ip - base);
            table[hash(load64(ip - 2))] = static_cast<UInt16>(end_position - 2);

            /// The position after the previous occurrence of the bytes at the last byte of the match.
            /// It is before `ip`: the positions of the table are before `ip - 1`.
            const size_t hash_last = hash(load64(ip - 1));
            const UInt8 * const continuation = base + table[hash_last] + 1;
            table[hash_last] = static_cast<UInt16>(end_position - 1);
            if (load64(continuation) != load64(ip))
                break;

            candidate = continuation;
            table[hash(load64(ip))] = static_cast<UInt16>(end_position);
        }
    }

    /// The last positions, one by one, with all the checks.
    if (ip <= last_start)
    {
        if (static_cast<size_t>(last_start - base) > MAX_OFFSET)
        {
            const UInt8 * const new_base = ip - WINDOW_KEEP;
            moveWindow(table, table_size, static_cast<size_t>(new_base - base));
            base = new_base;
        }

        do
        {
            const UInt64 value = load64(ip);
            const size_t hash0 = hash(value);
            const UInt8 * candidate = base + table[hash0];
            table[hash0] = static_cast<UInt16>(ip - base);
            if (static_cast<UInt32>(value) != load32(candidate))
            {
                ++ip;
                continue;
            }

            const UInt8 * const end = extendMatch(ip + MIN_MATCH, candidate + MIN_MATCH, match_limit);
            const size_t offset = static_cast<size_t>(ip - candidate);
            while (ip > anchor && candidate > src && ip[-1] == candidate[-1])
            {
                --ip;
                --candidate;
            }
            d = emitSequence(d, anchor, static_cast<size_t>(ip - anchor), offset, static_cast<size_t>(end - ip));
            ip = end;
            anchor = end;
        } while (ip <= last_start);
    }

    d = emitLastLiterals(d, anchor, static_cast<size_t>(src_end - anchor));
    return static_cast<size_t>(d - dst);
}

}

size_t compress(const char * source, size_t size, char * dest)
{
    const UInt8 * const src = reinterpret_cast<const UInt8 *>(source);
    UInt8 * const dst = reinterpret_cast<UInt8 *>(dest);

    /// A match starts at least 12 bytes before the end of the data and not at its first byte.
    if (size <= MATCH_START_MARGIN)
        return static_cast<size_t>(emitLastLiterals(dst, src, size) - dst);

    /// Small data does not need the whole table.
    /// The number of the bits is calculated here, before the size is compared to anything, so that it is not
    /// a constant for the compiler in the code for large data: the code with a constant shift was measured
    /// to be slower (one more instruction between the hash and the load from the table).
    const UInt32 table_bits = std::clamp<UInt32>(
        static_cast<UInt32>(std::bit_width(size - 1)) + TABLE_EXTRA_BITS, MIN_TABLE_BITS, TABLE_BITS);

    if (size < DENSE_LIMIT)
        return compressImpl<true>(src, size, dst, table_bits);
    return compressImpl<false>(src, size, dst, table_bits);
}

}
