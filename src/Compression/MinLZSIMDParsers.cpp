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

#include <Compression/MinLZSIMDEncoder.h>

#include <algorithm>

/** The parsers of the SIMD blocks: the search for matches of the levels 4 to 7. They are ports of `parse_fast.rs`,
  * `parse_block.rs`, `parse_better.rs` and `parse_best.rs` of the reference implementation (the `minlz` crate),
  * and find the same matches: the tables have the same sizes and are filled in the same order.
  *
  * All of them keep the positions of earlier data in hash tables. A new table reads as zeros, and the position 0
  * is a valid candidate: every candidate is compared with the data, and the search starts at the position 1,
  * so a candidate is always before the position.
  */
namespace DB::MinLZ::SIMDBlock
{

namespace
{

/// A hash table of 2^`TABLE_BITS` positions, zeroed. It is in the scratch memory of the encoder.
template <typename Position, UInt32 TABLE_BITS>
class PositionTable
{
public:
    static constexpr UInt32 BITS = TABLE_BITS;
    /// The size of the memory of the table. A table that follows it in the same piece of memory is aligned.
    static constexpr size_t BYTES = sizeof(Position) << BITS;
    static_assert(BYTES % alignof(UInt64) == 0);

    /// `memory` is `BYTES` bytes that are aligned for a position.
    explicit PositionTable(UInt8 * memory)
        : entries(reinterpret_cast<Position *>(memory))
    {
        memset(memory, 0, BYTES);
    }

    /// How many steps ahead the level 7 asks for its entries (see `prefetchEntries`). Measured: 8 steps are
    /// too few for the blocks of megabytes, whose entries are not in the cache at all.
    static constexpr size_t PREFETCH_DISTANCE = 16;

    [[nodiscard]] ALWAYS_INLINE Position get(size_t hash) const { return entries[hash]; }
    ALWAYS_INLINE void set(size_t hash, size_t value) { entries[hash] = static_cast<Position>(value); }
    ALWAYS_INLINE void prefetch(size_t hash) const { __builtin_prefetch(entries + hash, 1); }

private:
    Position * const entries;
};

/// The same table for the blocks that are much smaller than it: the entries are not zeroed, and a bit for every
/// entry says whether it has been set. The other entries read as zeros, so the table has what `PositionTable` has,
/// and the parser finds the same matches. Only the bits are zeroed (at the level 7: 160 KiB instead of 10 MiB),
/// and every read takes a test of a bit more. An entry that is not set is never read, so nothing depends
/// on the memory that was not written.
template <typename Position, UInt32 TABLE_BITS>
class SparsePositionTable
{
public:
    static constexpr UInt32 BITS = TABLE_BITS;
    /// The entries that a small block sets stay in the cache, so a shorter distance measures better here.
    static constexpr size_t PREFETCH_DISTANCE = 8;

    /// The size of the memory of the table: the entries, then a bit for every entry.
    static constexpr size_t ENTRIES_BYTES = sizeof(Position) << BITS;
    static constexpr size_t IS_SET_BYTES = sizeof(UInt64) << (BITS - 6);
    static constexpr size_t BYTES = ENTRIES_BYTES + IS_SET_BYTES;
    static_assert(ENTRIES_BYTES % alignof(UInt64) == 0);

    /// `memory` is `BYTES` bytes that are aligned for `UInt64`.
    explicit SparsePositionTable(UInt8 * memory)
        : entries(reinterpret_cast<Position *>(memory))
        , is_set(reinterpret_cast<UInt64 *>(memory + ENTRIES_BYTES))
    {
        memset(memory + ENTRIES_BYTES, 0, IS_SET_BYTES);
    }

    [[nodiscard]] ALWAYS_INLINE Position get(size_t hash) const
    {
        if ((is_set[hash >> 6] >> (hash & 63)) & 1)
            return entries[hash];
        return 0;
    }

    ALWAYS_INLINE void set(size_t hash, size_t value)
    {
        entries[hash] = static_cast<Position>(value);
        is_set[hash >> 6] |= UInt64(1) << (hash & 63);
    }

    ALWAYS_INLINE void prefetch(size_t hash) const { __builtin_prefetch(entries + hash, 1); }

private:
    Position * const entries;
    UInt64 * const is_set;
};

/// The number of equal bytes at `a` and at `b` (`b` < `a`) up to the end of the data.
ALWAYS_INLINE size_t matchLength(const UInt8 * src, size_t size, size_t a, size_t b)
{
    size_t length = 0;
    while (a + length + 8 <= size)
    {
        UInt64 difference = load64(src + a + length) ^ load64(src + b + length);
        if (difference)
            return length + (static_cast<size_t>(std::countr_zero(difference)) >> 3);
        length += 8;
    }
    while (a + length < size && src[a + length] == src[b + length])
        ++length;
    return length;
}

/// Moves `s` and `candidate` (below `s`) forward while the 8 bytes at them are equal and `s` is not above `last`:
/// to the first byte that differs, or to the first place where the 8 bytes are not compared.
ALWAYS_INLINE void extendMatch(const UInt8 * src, size_t & s, size_t candidate, size_t last)
{
    while (s <= last)
    {
        UInt64 difference = load64(src + s) ^ load64(src + candidate);
        if (difference)
        {
            s += static_cast<size_t>(std::countr_zero(difference)) >> 3;
            return;
        }
        s += 8;
        candidate += 8;
    }
}

/// The number of equal bytes before `a` and before `b`, at most `max_length`, which is at most `b` (`b` < `a`).
ALWAYS_INLINE size_t matchBack(const UInt8 * src, size_t a, size_t b, size_t max_length)
{
    size_t length = 0;
    while (length < max_length && src[a - length - 1] == src[b - length - 1])
        ++length;
    return length;
}

/** What a parser adds its operations with. The usual operations (at most `MAX_LONG_LENGTH` plain literals
  * and a match that one operation can hold) are added here, to the copy of the state of the streams that
  * the parser keeps in registers. The other ones are left to the encoder, with the state given back to it
  * for the call. The object is a local variable of the parser and its functions are inlined, so that its fields
  * are not in memory.
  */
struct Operations
{
    Encoder & encoder;
    const UInt8 * const src;
    const size_t size;
    const StreamBuffers buffers;
    StreamState state;
    /// The literals are added as they are, not as differences.
    const bool plain;
    /// The copy of `Encoder::no_overlap`, which the encoder changes when a chunk ends or runs out of its budget.
    bool no_overlap;

    ALWAYS_INLINE explicit Operations(Encoder & encoder_)
        : encoder(encoder_)
        , src(encoder_.src)
        , size(encoder_.size)
        , buffers(encoder_.buffers)
        , state(encoder_.state)
        , plain(encoder_.delta_divisor == 0)
        , no_overlap(encoder_.no_overlap)
    {
    }

    ALWAYS_INLINE void toEncoder() { encoder.state = state; }

    ALWAYS_INLINE void fromEncoder()
    {
        state = encoder.state;
        no_overlap = encoder.no_overlap;
    }

    [[nodiscard]] ALWAYS_INLINE size_t repeat() const { return state.repeat; }

    /// Whether `putMatch` can add the match.
    [[nodiscard]] ALWAYS_INLINE bool oneOperation(size_t offset, size_t length) const
    {
        return (length <= MAX_LENGTH && (offset >= length || !no_overlap)) || (length <= MAX_LONG_LENGTH && offset >= MAX_LENGTH);
    }

    /// Whether `putLiterals` and `putMatch` can add the literals from `from` to `base` and the match.
    [[nodiscard]] ALWAYS_INLINE bool isUsual(size_t from, size_t base, size_t offset, size_t length) const
    {
        return plain && base - from <= MAX_LONG_LENGTH && size - from >= MAX_LENGTH && oneOperation(offset, length);
    }

    ALWAYS_INLINE void endChunk()
    {
        toEncoder();
        encoder.endChunk();
        fromEncoder();
    }

    /// The literals from `from` to `base`, then a match of `length` bytes at `offset`.
    ALWAYS_INLINE void copyWithLiterals(size_t from, size_t base, size_t offset, size_t length)
    {
        if (likely(isUsual(from, base, offset, length)))
        {
            putBits(state, buffers, putOffset(state, buffers, offset));
            putLiterals(state, buffers, src + from, base - from);
            const UInt8 token = putLiteralLength(state, buffers, base - from);
            if (unlikely(putMatch(state, buffers, token, offset, length)))
                endChunk();
        }
        else
        {
            toEncoder();
            encoder.emitCopyWithLiterals(src + from, base - from, offset, length);
            fromEncoder();
        }
    }

    /// The literals from `from` to `base`, then a match of `length` bytes at the offset of the previous match.
    ALWAYS_INLINE void repeatWithLiterals(size_t from, size_t base, size_t length)
    {
        if (likely(isUsual(from, base, state.repeat, length)))
        {
            putLiterals(state, buffers, src + from, base - from);
            const UInt8 token = 1 | putLiteralLength(state, buffers, base - from);
            if (unlikely(putMatch(state, buffers, token, state.repeat, length)))
                endChunk();
        }
        else
        {
            toEncoder();
            encoder.emitRepeatWithLiterals(src + from, base - from, length);
            fromEncoder();
        }
    }

    /// A match of `length` bytes at `offset` right after the previous one.
    ALWAYS_INLINE void copy(size_t offset, size_t length)
    {
        if (likely(oneOperation(offset, length)))
        {
            putBits(state, buffers, putOffset(state, buffers, offset));
            if (unlikely(putMatch(state, buffers, 0, offset, length)))
                endChunk();
        }
        else
        {
            toEncoder();
            encoder.emitCopy(offset, length);
            fromEncoder();
        }
    }

    /// The literals from `from` to the end of the data, if there are any, after the last operation.
    ALWAYS_INLINE void finish(size_t from)
    {
        toEncoder();
        if (from < size)
            encoder.emitLastLiterals(src + from, size - from);
    }
};


/** The level 4. The table has the positions of the hashes of 8 bytes, and a match is 8 equal bytes at least.
  * At every step the positions s, s + 1 and s + 2 are tried, and the repeat offset at s + 1; the step grows
  * with the distance from the last match. Returns the position after the last operation.
  *
  * The loads need no checks: the data is longer than `MIN_SAVING`, `s` and what is in the table are
  * at most `s_limit`, which is 8 bytes before the end, and the candidates and the sources of the repeat offset
  * are below `s`.
  */
template <typename Table>
ALWAYS_INLINE size_t searchFast(Operations & operations, Table & table)
{
    constexpr size_t SKIP_LOG = 5;
    constexpr UInt32 BITS = Table::BITS;
    const UInt8 * const src = operations.src;
    const size_t size = operations.size;
    const size_t s_limit = size - INPUT_MARGIN;
    size_t next_emit = 0;
    size_t s = 1;
    UInt64 cv = load64(src + s);

    while (true)
    {
        size_t candidate = 0;
        while (true)
        {
            const size_t next_s = s + ((s - next_emit) >> SKIP_LOG) + 5;
            if (next_s > s_limit)
                return next_emit;

            const size_t hash0 = hash8(cv, BITS);
            const UInt64 cv1 = load64(src + s + 1);
            const size_t hash1 = hash8(cv1, BITS);
            candidate = table.get(hash0);
            const size_t candidate1 = table.get(hash1);
            table.set(hash0, s);
            table.set(hash1, s + 1);
            const UInt64 cv2 = load64(src + s + 2);
            const size_t hash2 = hash8(cv2, BITS);

            const size_t repeat = operations.repeat();
            if (static_cast<UInt32>(cv1) == load32(src + s + 1 - repeat))
            {
                size_t base = s + 1;
                const size_t source = base - repeat;
                base -= matchBack(src, base, source, std::min(source, base - next_emit));
                s += 5;
                extendMatch(src, s, s - repeat, s_limit);
                operations.repeatWithLiterals(next_emit, base, s - base);
                next_emit = s;
                if (s >= s_limit)
                    return next_emit;
                cv = load64(src + s);
                continue;
            }

            if (cv == load64(src + candidate))
                break;
            candidate = table.get(hash2);
            if (cv1 == load64(src + candidate1))
            {
                table.set(hash2, s + 2);
                candidate = candidate1;
                s += 1;
                break;
            }
            table.set(hash2, s + 2);
            if (cv2 == load64(src + candidate))
            {
                s += 2;
                break;
            }
            cv = load64(src + next_s);
            s = next_s;
        }

        size_t base = s;
        size_t offset = base - candidate;
        s += 8;
        extendMatch(src, s, s - offset, size - 8);
        operations.copyWithLiterals(next_emit, base, offset, s - base);

        /// The matches that follow one another without literals.
        while (true)
        {
            next_emit = s;
            if (s >= s_limit)
                return next_emit;

            const size_t hash_before = hash8(load64(src + s - 2), BITS);
            const UInt64 x = load64(src + s);
            const size_t hash = hash8(x, BITS);
            candidate = table.get(hash);
            table.set(hash_before, s - 2);
            table.set(hash, s);
            if (x != load64(src + candidate))
            {
                cv = load64(src + s + 1);
                s += 1;
                break;
            }
            offset = s - candidate;
            base = s;
            s += 8;
            extendMatch(src, s, s - offset, size - 8);
            operations.copy(offset, s - base);
        }
    }
}

template <typename Table>
NO_INLINE void parseFastWithTable(Encoder & encoder)
{
    Table table(encoder.scratch.get(Scratch::TABLES, Table::BYTES));
    Operations operations(encoder);
    operations.finish(searchFast(operations, table));
}


/** The level 5. The table has the positions of the hashes of 6 bytes, and a match is 4 equal bytes at least,
  * extended backwards over the literals. Otherwise as the level 4, with smaller steps.
  */
template <typename Table>
ALWAYS_INLINE size_t searchBlock(Operations & operations, Table & table)
{
    constexpr size_t SKIP_LOG = 6;
    constexpr UInt32 BITS = Table::BITS;
    const UInt8 * const src = operations.src;
    const size_t size = operations.size;
    const size_t s_limit = size - INPUT_MARGIN;
    size_t next_emit = 0;
    size_t s = 1;
    UInt64 cv = load64(src + s);

    while (true)
    {
        size_t candidate = 0;
        while (true)
        {
            const size_t next_s = s + ((s - next_emit) >> SKIP_LOG) + 4;
            if (next_s > s_limit)
                return next_emit;

            const size_t hash0 = hash6(cv, BITS);
            const size_t hash1 = hash6(cv >> 8, BITS);
            candidate = table.get(hash0);
            const size_t candidate1 = table.get(hash1);
            table.set(hash0, s);
            table.set(hash1, s + 1);
            const size_t hash2 = hash6(cv >> 16, BITS);

            const size_t repeat = operations.repeat();
            if (static_cast<UInt32>(cv >> 8) == load32(src + s + 1 - repeat))
            {
                size_t base = s + 1;
                const size_t source = base - repeat;
                base -= matchBack(src, base, source, std::min(source, base - next_emit));
                s += 5;
                extendMatch(src, s, s - repeat, s_limit);
                operations.repeatWithLiterals(next_emit, base, s - base);
                next_emit = s;
                if (s >= s_limit)
                    return next_emit;
                cv = load64(src + s);
                continue;
            }

            if (static_cast<UInt32>(cv) == load32(src + candidate))
                break;
            candidate = table.get(hash2);
            if (static_cast<UInt32>(cv >> 8) == load32(src + candidate1))
            {
                table.set(hash2, s + 2);
                candidate = candidate1;
                s += 1;
                break;
            }
            table.set(hash2, s + 2);
            if (static_cast<UInt32>(cv >> 16) == load32(src + candidate))
            {
                s += 2;
                break;
            }
            cv = load64(src + next_s);
            s = next_s;
        }

        const size_t back = matchBack(src, s, candidate, std::min(candidate, s - next_emit));
        candidate -= back;
        s -= back;
        size_t base = s;
        size_t offset = base - candidate;
        s += 4;
        extendMatch(src, s, s - offset, size - 8);
        operations.copyWithLiterals(next_emit, base, offset, s - base);

        /// The matches that follow one another without literals.
        while (true)
        {
            next_emit = s;
            if (s >= s_limit)
                return next_emit;

            UInt64 x = load64(src + s - 2);
            const size_t hash_before = hash6(x, BITS);
            x >>= 16;
            const size_t hash = hash6(x, BITS);
            candidate = table.get(hash);
            table.set(hash_before, s - 2);
            table.set(hash, s);
            if (static_cast<UInt32>(x) != load32(src + candidate))
            {
                cv = load64(src + s + 1);
                s += 1;
                break;
            }
            offset = s - candidate;
            base = s;
            s += 4;
            extendMatch(src, s, s - offset, size - 8);
            operations.copy(offset, s - base);
        }
    }
}

template <typename Table>
NO_INLINE void parseBlockWithTable(Encoder & encoder)
{
    Table table(encoder.scratch.get(Scratch::TABLES, Table::BYTES));
    Operations operations(encoder);
    operations.finish(searchBlock(operations, table));
}


/** The level 6. A table of the positions of the hashes of 7 bytes and a table of the positions of the hashes
  * of 4 bytes; a match of the first one is preferred. The positions inside a match are added to the tables.
  */
template <typename LongTable, typename ShortTable>
ALWAYS_INLINE size_t searchBetter(Operations & operations, LongTable & long_table, ShortTable & short_table)
{
    constexpr UInt32 LONG_BITS = LongTable::BITS;
    constexpr UInt32 SHORT_BITS = ShortTable::BITS;
    /// The four bytes after the first one.
    constexpr UInt64 REPEAT_MASK = 0xFFFFFFFF00ULL;
    const UInt8 * const src = operations.src;
    const size_t size = operations.size;
    const size_t s_limit = size - INPUT_MARGIN;
    size_t next_emit = 0;
    size_t s = 1;
    UInt64 cv = load64(src + s);

    /// The largest offsets of the new matches of 4 and of 5 bytes that are taken: farther ones cost more than
    /// their literals. Up to 2 KiB the streams of the operations are stored, so every token, literal length
    /// and offset symbol costs 8 bits; in larger blocks the bits of the offset grow with the offset.
    /// Between 2 and 8 KiB fewer operations can make a coded stream stored, so the bound is looser there.
    size_t max_offset_of_4 = 1023;
    size_t max_offset_of_5 = 16383;
    if (size <= 2048)
    {
        max_offset_of_4 = 127;
        max_offset_of_5 = 511;
    }
    else if (size <= 8192)
    {
        max_offset_of_4 = 2047;
    }

    while (true)
    {
        size_t candidate = 0;
        size_t next_s = 0;
        size_t base = 0;
        size_t offset = 0;
        size_t length = 0;
        bool is_repeat = false;
        while (true)
        {
            next_s = s + std::min<size_t>(100, ((s - next_emit) >> 7) + 1);
            if (next_s > s_limit)
                return next_emit;

            size_t hash_long = hash7(cv, LONG_BITS);
            const size_t hash_short = hash4(cv, SHORT_BITS);
            candidate = long_table.get(hash_long);
            const size_t candidate_short = short_table.get(hash_short);
            long_table.set(hash_long, s);
            short_table.set(hash_short, s);

            const UInt64 value_long = load64(src + candidate);
            const UInt64 value_short = load64(src + candidate_short);
            if (cv == value_long)
                break;

            const size_t repeat = operations.repeat();
            if ((cv & REPEAT_MASK) == (load64(src + s - repeat) & REPEAT_MASK))
            {
                base = s + 1;
                const size_t source = base - repeat;
                base -= matchBack(src, base, source, std::min(source, base - next_emit));
                length = matchLength(src, size, base, base - repeat);
                offset = repeat;
                is_repeat = true;
                break;
            }

            if (static_cast<UInt32>(cv) == static_cast<UInt32>(value_long))
                break;
            if (static_cast<UInt32>(cv) == static_cast<UInt32>(value_short))
            {
                hash_long = hash7(cv >> 8, LONG_BITS);
                candidate = long_table.get(hash_long);
                long_table.set(hash_long, s + 1);
                if (static_cast<UInt32>(cv >> 8) == load32(src + candidate))
                {
                    s += 1;
                    break;
                }
                candidate = candidate_short;
                break;
            }
            cv = load64(src + next_s);
            s = next_s;
        }

        if (!is_repeat)
        {
            const size_t back = matchBack(src, s, candidate, std::min(candidate, s - next_emit));
            candidate -= back;
            s -= back;
            base = s;
            offset = base - candidate;
            length = matchLength(src, size, base, candidate);
            /// The match is not smaller than its literals.
            if (length <= 5 && offset > ((length & 1) ? max_offset_of_5 : max_offset_of_4) && operations.repeat() != offset)
            {
                s = next_s + 1;
                if (s >= s_limit)
                    return next_emit;
                cv = load64(src + s);
                continue;
            }
        }

        /// A match of `MAX_LENGTH` + 1 bytes needs an escape, so its last byte is left as a literal.
        if (length == MAX_LENGTH + 1)
            --length;
        if (is_repeat)
            operations.repeatWithLiterals(next_emit, base, length);
        else
            operations.copyWithLiterals(next_emit, base, offset, length);
        s = base + length;
        next_emit = s;
        if (s >= s_limit)
            return next_emit;

        /// The match is 4 bytes at least, so the positions are in it and 8 bytes can be loaded at them.
        size_t index0 = base + 1;
        size_t index1 = s - 2;
        if (is_repeat)
        {
            while (index0 < index1)
            {
                const UInt64 cv0 = load64(src + index0);
                const UInt64 cv1 = load64(src + index1);
                long_table.set(hash7(cv0, LONG_BITS), index0);
                short_table.set(hash4(cv0 >> 8, SHORT_BITS), index0 + 1);
                long_table.set(hash7(cv1, LONG_BITS), index1);
                short_table.set(hash4(cv1 >> 8, SHORT_BITS), index1 + 1);
                index0 += 2;
                index1 -= 2;
            }
            cv = load64(src + s);
            continue;
        }

        {
            const UInt64 cv0 = load64(src + index0);
            const UInt64 cv1 = load64(src + index1);
            long_table.set(hash7(cv0, LONG_BITS), index0);
            short_table.set(hash4(cv0 >> 8, SHORT_BITS), index0 + 1);
            long_table.set(hash7(cv1, LONG_BITS), index1);
            short_table.set(hash4(cv1 >> 8, SHORT_BITS), index1 + 1);
        }
        index0 += 1;
        index1 -= 1;
        cv = load64(src + s);

        size_t index2 = (index0 + index1 + 1) >> 1;
        while (index2 < index1)
        {
            const UInt64 cv0 = load64(src + index0);
            const UInt64 cv2 = load64(src + index2);
            long_table.set(hash7(cv0, LONG_BITS), index0);
            long_table.set(hash7(cv2, LONG_BITS), index2);
            index0 += 2;
            index2 += 2;
        }
    }
}

template <typename LongTable, typename ShortTable>
NO_INLINE void parseBetterWithTables(Encoder & encoder)
{
    /// Both tables in one piece of the scratch memory.
    UInt8 * const tables = encoder.scratch.get(Scratch::TABLES, LongTable::BYTES + ShortTable::BYTES);
    LongTable long_table(tables);
    ShortTable short_table(tables + LongTable::BYTES);
    Operations operations(encoder);
    operations.finish(searchBetter(operations, long_table, short_table));
}


/** The level 7. An entry of the tables has the last two positions of a hash (of 8 bytes and of 4 bytes),
  * and all of them are tried at a position, at the two positions after it once there is a match, and at the end
  * of the best match. The matches are compared by the estimate of what they save in the block.
  */
constexpr UInt32 BEST_LONG_BITS = 20;
constexpr UInt32 BEST_SHORT_BITS = 18;
/// Two more than `INPUT_MARGIN`: 8 bytes are loaded at the two positions after the current one.
constexpr size_t BEST_INPUT_MARGIN = 8 + 2;
constexpr size_t BEST_MAX_SKIP = 64;
/// The estimates of the sizes are in 1/16 of a bit.
constexpr Int64 ESCAPE_COST = 6 * 16;

ALWAYS_INLINE size_t currentPosition(UInt64 entry) { return entry & 0xFFFFFFFF; }
ALWAYS_INLINE size_t previousPosition(UInt64 entry) { return entry >> 32; }

/// A match at `s` with the data at `source`.
struct Match
{
    size_t source = 0;
    size_t s = 0;
    size_t length = 0;
    Int64 score = 0;
    bool is_repeat = false;
    /// The four bytes after the byte that follows the match continue it.
    bool next_is_repeat = false;
};

struct BestMatchFinder
{
    const UInt8 * const src;
    const size_t size;
    const size_t s_limit;
    size_t next_emit = 0;
    /// The costs of a literal, of a token, of an offset symbol and of a literal length.
    Int64 literal_cost;
    Int64 token_cost;
    Int64 symbol_cost;
    Int64 literal_length_cost;
    Match best;

    /// Replaces `best` with the match of `s` with `source` (below `s`), whose first `checked` bytes are equal,
    /// if it is better.
    NO_INLINE void extend(size_t source, size_t s, size_t checked, bool is_repeat)
    {
        size_t position = s + checked;
        size_t end = source + checked;
        while (position < size)
        {
            if (size - position < 8)
            {
                if (src[position] == src[end])
                {
                    ++end;
                    ++position;
                    continue;
                }
                break;
            }
            UInt64 difference = load64(src + position) ^ load64(src + end);
            if (difference)
            {
                end += static_cast<size_t>(std::countr_zero(difference)) >> 3;
                break;
            }
            position += 8;
            end += 8;
        }

        const size_t back = matchBack(src, s, source, std::min(source, s - next_emit));
        const size_t match_source = source - back;
        const size_t match_s = s - back;
        const size_t length = end - match_source;

        /// The larger the better. The literals before the match cost `literal_cost` * `match_s`,
        /// less a constant.
        Int64 score = literal_cost * (static_cast<Int64>(length) - static_cast<Int64>(match_s)) - token_cost;
        if (match_s - next_emit > MAX_LENGTH)
            score -= ESCAPE_COST;
        if (match_s > next_emit)
            score -= literal_length_cost;
        const size_t distance = match_s - match_source;
        if (!is_repeat)
        {
            const Int64 width = std::bit_width(distance);
            score -= symbol_cost + 16 * std::max<Int64>(width - 4, 0);
        }
        if (distance < MAX_LENGTH)
            score -= token_cost * static_cast<Int64>((length - 1) / MAX_LENGTH);
        else if (length > MAX_LENGTH)
            score -= ESCAPE_COST;

        /// No saving: a better one may be found.
        if (!is_repeat && score <= -literal_cost * static_cast<Int64>(match_s))
            return;

        bool next_is_repeat = false;
        /// The match ends before `s_limit`, so there are `BEST_INPUT_MARGIN` bytes after it.
        if (match_s + length < s_limit)
            next_is_repeat = load32(src + match_s + length + 1) == load32(src + match_source + length + 1);

        if (best.length != 0)
        {
            bool keep = false;
            if (best.score != score)
                keep = best.score > score;
            else if (best.s != match_s)
                /// The one that starts earlier: the next match is probably found right after it.
                keep = best.s < match_s;
            else if (best.next_is_repeat != next_is_repeat)
                keep = best.next_is_repeat;
            else
                /// The one with the smaller offset.
                keep = best.source > match_source;
            if (keep)
                return;
        }
        best = Match{
            .source = match_source,
            .s = match_s,
            .length = length,
            .score = score,
            .is_repeat = is_repeat,
            .next_is_repeat = next_is_repeat};
    }

    /// Tries the candidate `source` at `s`, where the data has the four bytes `first`.
    /// There must be four bytes of the data at `s`.
    ALWAYS_INLINE void tryMatch(size_t source, size_t s, UInt32 first)
    {
        /// The offset of the best match is not tried again.
        if (s > source && (best.length == 0 || best.s - best.source != s - source) && load32(src + source) == first)
            extend(source, s, 4, false);
    }

    /// Tries the repeat offset: `source` is below `s`. A repeat of two bytes gives close to nothing:
    /// it can make a section of literals, a repeat of two bytes and literals, whose overhead eats the gain.
    /// Three bytes give a consistent improvement.
    ALWAYS_INLINE void tryRepeat(size_t source, size_t s, UInt32 first)
    {
        constexpr UInt32 MASK = 0xFFFFFF;
        if (!best.is_repeat && (load32(src + source) & MASK) == (first & MASK))
            extend(source, s, 3, true);
    }
};

/// The tables are larger than the cache, and the positions of the search are known in advance: the entries
/// of the position that is `PREFETCH_DISTANCE` steps ahead are asked for at every step.
template <typename LongTable, typename ShortTable>
ALWAYS_INLINE void prefetchEntries(
    const UInt8 * src, size_t position, size_t s_limit, const LongTable & long_table, const ShortTable & short_table)
{
    if (position <= s_limit)
    {
        const UInt64 cv = load64(src + position);
        long_table.prefetch(hash8(cv, LongTable::BITS));
        short_table.prefetch(hash4(cv, ShortTable::BITS));
    }
}

/// Returns when the last operation is added.
template <typename LongTable, typename ShortTable>
ALWAYS_INLINE void searchBest(Encoder & encoder, BestMatchFinder & finder, LongTable & long_table, ShortTable & short_table)
{
    constexpr UInt32 LONG_BITS = LongTable::BITS;
    constexpr UInt32 SHORT_BITS = ShortTable::BITS;
    const UInt8 * const src = finder.src;
    const size_t s_limit = finder.s_limit;
    size_t s = 1;
    UInt64 cv = load64(src + s);

    /// The loads need no checks: `s` is below `s_limit`, the tables have zeros or positions below `s`,
    /// and the candidates are checked to be below the position that they are tried at.
    while (true)
    {
        finder.best = Match{};
        while (true)
        {
            size_t next_s = ((s - finder.next_emit) >> 8) + 1;
            if (next_s > BEST_MAX_SKIP)
                next_s = s + BEST_MAX_SKIP;
            else
                next_s += s;
            if (next_s > s_limit)
                return;

            prefetchEntries(src, s + LongTable::PREFETCH_DISTANCE * (next_s - s), s_limit, long_table, short_table);

            const size_t hash_long = hash8(cv, LONG_BITS);
            const size_t hash_short = hash4(cv, SHORT_BITS);
            const UInt64 candidate_long = long_table.get(hash_long);
            const UInt64 candidate_short = short_table.get(hash_short);

            const size_t repeat = encoder.state.repeat;
            finder.tryMatch(currentPosition(candidate_long), s, static_cast<UInt32>(cv));
            finder.tryMatch(previousPosition(candidate_long), s, static_cast<UInt32>(cv));
            finder.tryMatch(currentPosition(candidate_short), s, static_cast<UInt32>(cv));
            finder.tryMatch(previousPosition(candidate_short), s, static_cast<UInt32>(cv));
            finder.tryRepeat(s - repeat, s, static_cast<UInt32>(cv));
            finder.tryRepeat(s - repeat + 1, s + 1, static_cast<UInt32>(cv >> 8));

            if (finder.best.length > 0)
            {
                UInt64 next_short = short_table.get(hash4(cv >> 8, SHORT_BITS));
                size_t s_forward = s + 1;
                UInt64 cv_forward = load64(src + s_forward);
                UInt64 next_long = long_table.get(hash8(cv_forward, LONG_BITS));
                finder.tryMatch(currentPosition(next_short), s_forward, static_cast<UInt32>(cv_forward));
                finder.tryMatch(previousPosition(next_short), s_forward, static_cast<UInt32>(cv_forward));
                finder.tryMatch(currentPosition(next_long), s_forward, static_cast<UInt32>(cv_forward));
                finder.tryMatch(previousPosition(next_long), s_forward, static_cast<UInt32>(cv_forward));

                ++s_forward;
                cv_forward = load64(src + s_forward);
                next_long = long_table.get(hash8(cv_forward, LONG_BITS));
                finder.tryRepeat(s_forward - repeat, s_forward, static_cast<UInt32>(cv_forward));
                next_short = short_table.get(hash4(cv_forward, SHORT_BITS));
                finder.tryMatch(currentPosition(next_short), s_forward, static_cast<UInt32>(cv_forward));
                finder.tryMatch(previousPosition(next_short), s_forward, static_cast<UInt32>(cv_forward));
                finder.tryMatch(currentPosition(next_long), s_forward, static_cast<UInt32>(cv_forward));
                finder.tryMatch(previousPosition(next_long), s_forward, static_cast<UInt32>(cv_forward));

                /// A match at the end of the best match, moved back to its start, can be better. Some bytes
                /// at the start may differ: the sweet spot is one or two bytes, depending on the data.
                /// The bytes before it are compared backwards in `extend`, and are a part of the match if equal.
                constexpr size_t SKIP_BEGINNING = 2;
                constexpr size_t SKIP_END = 1;
                const size_t s_at_end = finder.best.s + finder.best.length - SKIP_END;
                if (s_at_end < s_limit)
                {
                    const size_t s_back = finder.best.s + SKIP_BEGINNING - SKIP_END;
                    /// The best match is three bytes at least.
                    const size_t back_length = finder.best.length - SKIP_BEGINNING;
                    const UInt32 first = load32(src + s_back);
                    const UInt64 at_end = load64(src + s_at_end);

                    UInt64 next = long_table.get(hash8(at_end, LONG_BITS));
                    if (currentPosition(next) > back_length)
                        finder.tryMatch(currentPosition(next) - back_length, s_back, first);
                    if (previousPosition(next) > back_length)
                        finder.tryMatch(previousPosition(next) - back_length, s_back, first);
                    /// Quite a small gain, but generally a benefit on very compressible data.
                    next = short_table.get(hash4(at_end, SHORT_BITS));
                    if (currentPosition(next) > back_length)
                        finder.tryMatch(currentPosition(next) - back_length, s_back, first);
                    if (previousPosition(next) > back_length)
                        finder.tryMatch(previousPosition(next) - back_length, s_back, first);
                }
            }

            long_table.set(hash_long, s | (candidate_long << 32));
            short_table.set(hash_short, s | (candidate_short << 32));

            if (finder.best.length > 0)
                break;

            cv = load64(src + next_s);
            s = next_s;
        }

        const size_t first_index = s + 1;
        const Match best = finder.best;
        s = best.s;
        const size_t base = s;
        size_t offset = s - best.source;
        s += best.length;
        size_t length = best.length;
        if (offset < MAX_LENGTH && length > 2 * MAX_LENGTH)
            length = MAX_LENGTH;
        if (best.is_repeat)
            encoder.emitRepeatWithLiterals(src + finder.next_emit, base - finder.next_emit, length);
        else
            encoder.emitCopyWithLiterals(src + finder.next_emit, base - finder.next_emit, offset, length);
        if (length < best.length)
        {
            /// The matches above `MAX_LENGTH` bytes need an offset of `MAX_LENGTH` at least. A multiple
            /// of a shorter period is one, so the rest takes operations of up to `MAX_LONG_LENGTH` bytes.
            offset *= (MAX_LENGTH + offset - 1) / offset;
            encoder.emitCopy(offset, best.length - length);
        }

        finder.next_emit = s;
        if (s >= s_limit)
            return;

        /// The first steps of the search after the match.
        for (size_t i = 0; i < LongTable::PREFETCH_DISTANCE; ++i)
            prefetchEntries(src, s + i, s_limit, long_table, short_table);

        for (size_t i = first_index; i < s; ++i)
        {
            const UInt64 cv0 = load64(src + i);
            const size_t hash_long = hash8(cv0, LONG_BITS);
            const size_t hash_short = hash4(cv0, SHORT_BITS);
            long_table.set(hash_long, i | (long_table.get(hash_long) << 32));
            short_table.set(hash_short, i | (short_table.get(hash_short) << 32));
        }
        cv = load64(src + s);
    }
}

template <typename LongTable, typename ShortTable>
NO_INLINE void parseBestWithTables(Encoder & encoder)
{
    /// Both tables in one piece of the scratch memory.
    UInt8 * const tables = encoder.scratch.get(Scratch::TABLES, LongTable::BYTES + ShortTable::BYTES);
    LongTable long_table(tables);
    ShortTable short_table(tables + LongTable::BYTES);
    const UInt8 * const src = encoder.src;
    const size_t size = encoder.size;

    Int64 token_cost = 4 * 16;
    Int64 symbol_cost = 7 * 16;
    Int64 literal_length_cost = 0;
    /// Up to 2 KiB the streams of the operations are stored with 8 bits per value, and a match that splits
    /// a run of literals adds a literal length. Slightly lower costs than that measure best.
    if (size <= 2048)
    {
        token_cost = 7 * 16;
        symbol_cost = 8 * 16;
        literal_length_cost = 6 * 16;
    }
    /// A literal costs the mean length of the code of the data, which fits the data better than a fixed cost.
    Int64 literal_cost = 8 * 16;
    const size_t coded_bits = encoder.literalBits(src, size);
    if (coded_bits + BLOCK_BITS + TABLE_BITS < 8 * size)
        literal_cost = static_cast<Int64>(16 * coded_bits / size);

    BestMatchFinder finder{
        .src = src,
        .size = size,
        .s_limit = size - BEST_INPUT_MARGIN,
        .next_emit = 0,
        .literal_cost = literal_cost,
        .token_cost = token_cost,
        .symbol_cost = symbol_cost,
        .literal_length_cost = literal_length_cost,
        .best = {}};
    searchBest(encoder, finder, long_table, short_table);

    if (finder.next_emit < size)
        encoder.emitLastLiterals(src + finder.next_emit, size - finder.next_emit);
}

/// The blocks up to this size have positions of 16 bits in the tables, and smaller tables.
constexpr size_t MAX_SIZE_OF_SHORT_POSITIONS = 65536;

/// The blocks up to these sizes have the tables that are not zeroed. The sizes are measured, on data that
/// compresses well (few reads of the tables, so zeroing is most of the time of a small block) and on data that
/// does not: above them, the test of a bit at every read costs more than zeroing the tables does.
/// The tables of the levels 4 and 5 are 16 and 32 KiB for these blocks, of the level 6 144 KiB, of the level 7 10 MiB.
constexpr size_t MAX_SIZE_OF_SPARSE_FAST = 512;
constexpr size_t MAX_SIZE_OF_SPARSE_BLOCK = 1024;
constexpr size_t MAX_SIZE_OF_SPARSE_BETTER = 2048;
constexpr size_t MAX_SIZE_OF_SPARSE_BEST = 128 * 1024;

}


void parseFast(Encoder & encoder)
{
    if (encoder.size <= MAX_SIZE_OF_SPARSE_FAST)
        parseFastWithTable<SparsePositionTable<UInt16, 13>>(encoder);
    else if (encoder.size <= MAX_SIZE_OF_SHORT_POSITIONS)
        parseFastWithTable<PositionTable<UInt16, 13>>(encoder);
    else
        parseFastWithTable<PositionTable<UInt32, 13>>(encoder);
}

void parseBlock(Encoder & encoder)
{
    if (encoder.size <= MAX_SIZE_OF_SPARSE_BLOCK)
        parseBlockWithTable<SparsePositionTable<UInt16, 14>>(encoder);
    else if (encoder.size <= MAX_SIZE_OF_SHORT_POSITIONS)
        parseBlockWithTable<PositionTable<UInt16, 14>>(encoder);
    else
        parseBlockWithTable<PositionTable<UInt32, 15>>(encoder);
}

void parseBetter(Encoder & encoder)
{
    if (encoder.size <= MAX_SIZE_OF_SPARSE_BETTER)
        parseBetterWithTables<SparsePositionTable<UInt16, 16>, SparsePositionTable<UInt16, 13>>(encoder);
    else if (encoder.size <= MAX_SIZE_OF_SHORT_POSITIONS)
        parseBetterWithTables<PositionTable<UInt16, 16>, PositionTable<UInt16, 13>>(encoder);
    else
        parseBetterWithTables<PositionTable<UInt32, 17>, PositionTable<UInt32, 14>>(encoder);
}

void parseBest(Encoder & encoder)
{
    if (encoder.size <= MAX_SIZE_OF_SPARSE_BEST)
        parseBestWithTables<SparsePositionTable<UInt64, BEST_LONG_BITS>, SparsePositionTable<UInt64, BEST_SHORT_BITS>>(encoder);
    else
        parseBestWithTables<PositionTable<UInt64, BEST_LONG_BITS>, PositionTable<UInt64, BEST_SHORT_BITS>>(encoder);
}

}
