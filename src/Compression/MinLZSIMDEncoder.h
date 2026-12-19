#pragma once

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

#include <Compression/MinLZ.h>
#include <Compression/MinLZPivco.h>
#include <Compression/MinLZSIMDBlock.h>

#include <base/defines.h>
#include <base/unaligned.h>

#include <bit>
#include <cstring>

/** The encoder of the SIMD blocks of MinLZ: what its two parts share. This header is internal:
  * it is for MinLZSIMDEncoder.cpp (the streams, the entropy stage and the block) and MinLZSIMDParsers.cpp
  * (the search for matches of every level).
  *
  * A parser adds operations (literals and a match) to the encoder. The encoder collects them in the streams
  * of the current chunk, codes the chunk when it is full, and codes the literals and writes the block at the end.
  * Both are ports of the reference implementation (the `minlz` crate: `block/simd/encode.rs` and `parse_*.rs`),
  * and write the same bytes.
  */
namespace DB::MinLZ::SIMDBlock
{

/// The chunk limit in the flags of the block, and the number of operations in a chunk that it means.
constexpr UInt8 CHUNK_LIMIT = 5;
constexpr size_t CHUNK_OPERATIONS = size_t(1024) << CHUNK_LIMIT;
/// The longest run of literals and the longest match of one operation: they take an escape byte.
constexpr size_t MAX_LONG_LENGTH = MAX_LENGTH + 1 + 255;
/// The estimate of the overhead of a pivco block, in bits.
constexpr size_t BLOCK_BITS = 32 * 8;
/// Added to the cost of a new table: every table takes time to decode.
constexpr size_t TABLE_BITS = 64 * 8;
/// The parsers load 8 bytes at a position, so they stop the search this many bytes before the end.
constexpr size_t INPUT_MARGIN = 8;

inline ALWAYS_INLINE UInt8 load8(const UInt8 * p) { return *p; }
inline ALWAYS_INLINE UInt32 load32(const UInt8 * p) { return unalignedLoadLittleEndian<UInt32>(p); }
inline ALWAYS_INLINE UInt64 load64(const UInt8 * p) { return unalignedLoadLittleEndian<UInt64>(p); }

/// The hash functions of the parsers: the lowest 4, 6, 7 or 8 bytes of `value` multiplied by a constant
/// modulo 2^32 or 2^64; the upper `bits` bits of the product. The multiplication wraps around on purpose.
inline ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 hash4(UInt64 value, UInt32 bits)
{
    return (static_cast<UInt32>(value) * 2654435761U) >> (32 - bits);
}

inline ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 hash6(UInt64 value, UInt32 bits)
{
    return static_cast<UInt32>(((value << 16) * 227718039650203ULL) >> (64 - bits));
}

inline ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 hash7(UInt64 value, UInt32 bits)
{
    return static_cast<UInt32>(((value << 8) * 58295818150454627ULL) >> (64 - bits));
}

inline ALWAYS_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 hash8(UInt64 value, UInt32 bits)
{
    return static_cast<UInt32>((value * 0xcf1bbcdcb7a56463ULL) >> (64 - bits));
}

/// The streams of the current chunk and the literals of the block. Every stream has room for the values
/// of a full chunk (see `Encoder::MemoryLayout`), so the stores below need no checks.
struct StreamBuffers
{
    /// One byte per operation: the repeat bit, the literals bit and the code of the length of the match.
    UInt8 * tokens = nullptr;
    /// One byte per operation with literals.
    UInt8 * literal_lengths = nullptr;
    /// One byte per operation with a new offset.
    UInt8 * offset_symbols = nullptr;
    /// One byte per length above `MAX_LENGTH`.
    UInt8 * escapes = nullptr;
    /// The lower bits of the offsets.
    UInt8 * raw = nullptr;
    /// The literals of the block, and after them, at the level that tries both, the same literals as differences.
    UInt8 * literals = nullptr;
};

/// The sizes of the streams of the current chunk and the place in the data. A parser keeps a copy of this
/// in registers while it adds the usual operations itself, and gives it back to the encoder for the other ones.
struct StreamState
{
    size_t num_tokens = 0;
    size_t num_literal_lengths = 0;
    size_t num_offsets = 0;
    size_t num_escapes = 0;
    /// The bytes of `raw` that are full.
    size_t num_raw = 0;
    size_t num_literals = 0;
    /// The raw bits that are not in `raw` yet, less than 32 of them.
    UInt64 bits = 0;
    size_t num_bits = 0;
    /// The data before this position is covered by the operations.
    size_t position = 0;
    /// The offset of the last match.
    size_t repeat = 1;
    /// A match of the chunk of at most `MAX_LENGTH` bytes is longer than its offset,
    /// so the chunk cannot have the flag of no overlaps.
    bool overlap = false;
};

/// The raw bits of an offset and their number.
struct RawBits
{
    UInt64 value;
    size_t count;
};

/// Adds the symbol of the offset of a match, and returns its raw bits for `putBits`.
inline ALWAYS_INLINE RawBits putOffset(StreamState & state, const StreamBuffers & buffers, size_t offset)
{
    /// With the bit 3 set, the offsets below 16 are their own symbols without raw bits, and need no branch.
    size_t count = static_cast<size_t>(std::bit_width(offset | 8)) - 4;
    buffers.offset_symbols[state.num_offsets] = static_cast<UInt8>(8 * count + (offset >> count));
    ++state.num_offsets;
    return RawBits{.value = offset & ((size_t(1) << count) - 1), .count = count};
}

/// Adds the raw bits: at most 20, as the offsets are below 2^24.
inline ALWAYS_INLINE void putBits(StreamState & state, const StreamBuffers & buffers, RawBits raw_bits)
{
    /// Four bytes are stored every time and the position moves when they are full: the bits come at an irregular
    /// pace, so a branch here would be mispredicted. `raw` has room for it after the bits of a full chunk.
    UInt64 bits = state.bits | (raw_bits.value << state.num_bits);
    size_t num_bits = state.num_bits + raw_bits.count;
    unalignedStoreLittleEndian<UInt32>(buffers.raw + state.num_raw, static_cast<UInt32>(bits));
    size_t full = num_bits >> 5;
    state.num_raw += full << 2;
    state.bits = bits >> (full << 5);
    state.num_bits = num_bits & 31;
}

/// Adds the number of the literals of an operation, at most `MAX_LONG_LENGTH`, and returns the literals bit
/// of its token.
inline ALWAYS_INLINE UInt8 putLiteralLength(StreamState & state, const StreamBuffers & buffers, size_t length)
{
    /// Operations with and without literals alternate without a pattern, so there is no branch on it:
    /// the value is stored and the stream grows by one or by zero.
    size_t has_literals = length != 0;
    buffers.literal_lengths[state.num_literal_lengths] = static_cast<UInt8>(length < MAX_LENGTH + 1 ? length : MAX_LENGTH + 1);
    state.num_literal_lengths += has_literals;
    if (length > MAX_LENGTH)
    {
        buffers.escapes[state.num_escapes] = static_cast<UInt8>(length - MAX_LENGTH - 1);
        ++state.num_escapes;
    }
    return static_cast<UInt8>(has_literals << 1);
}

/// Adds `length` literals (at most `MAX_LONG_LENGTH`) from `from`. There must be at least `MAX_LENGTH` bytes
/// of the data from `from`: a short run is copied as `MAX_LENGTH` bytes. The buffer of the literals is as long
/// as the data and the literals are not after their place in the data, so it has as much room.
inline ALWAYS_INLINE void putLiterals(StreamState & state, const StreamBuffers & buffers, const UInt8 * from, size_t length)
{
    UInt8 * to = buffers.literals + state.num_literals;
    if (length > MAX_LENGTH)
        memcpy(to, from, length);
    else
        memcpy(to, from, MAX_LENGTH);
    state.num_literals += length;
    state.position += length;
}

/// Adds an operation with the literals bit and the repeat bit in `token` and a match of `length` bytes that
/// one operation can hold (see `oneOperation` of the parsers). Returns true if the chunk is full.
inline ALWAYS_INLINE bool putMatch(StreamState & state, const StreamBuffers & buffers, UInt8 token, size_t offset, size_t length)
{
    state.repeat = offset;
    if (length > MAX_LENGTH)
    {
        buffers.escapes[state.num_escapes] = static_cast<UInt8>(length - MAX_LENGTH - 1);
        ++state.num_escapes;
        token |= static_cast<UInt8>((MAX_LENGTH + 1) << 2);
    }
    else
    {
        token |= static_cast<UInt8>(length << 2);
        state.overlap |= offset < length;
    }
    buffers.tokens[state.num_tokens] = token;
    ++state.num_tokens;
    state.position += length;
    return state.num_tokens == CHUNK_OPERATIONS;
}

/// A table of a stream: the code lengths, the form in which they are written to the block, and the coding tree,
/// which is built only when the table is used.
struct StreamTable
{
    Pivco::Table tree;
    UInt8 lengths[256] = {};
    /// `MODE_CODE_LENGTHS`, `MODE_CLASS_LENGTHS` or `MODE_DELTA_LENGTHS`.
    size_t mode = 0;
    size_t serialized_size = 0;
    UInt8 serialized[128] = {};

    /// The size in bits of the values with these counts coded with the table; false if a counted value has no code.
    bool cost(const UInt64 * histogram, size_t symbols, size_t & bits) const;
    /// The Huffman code of the counts as the code lengths of the stream. Some count must not be zero.
    void setCodeLengths(size_t stream, const UInt64 * histogram);
    /// The best code that the lengths of the classes of the layout can give for the counts.
    void setClassLengths(size_t layout, const UInt64 * histogram, size_t symbols);

private:
    void setSerialized(const UInt8 * values, size_t count);
};

/// The records of the chunks or of the blocks of literals, which are written after the data that they describe.
struct Records
{
    UInt8 * data = nullptr;
    size_t size = 0;

    void append(const UInt8 * bytes, size_t count)
    {
        memcpy(data + size, bytes, count);
        size += count;
    }

    void appendVarint(UInt64 value)
    {
        while (value >= 0x80)
        {
            data[size] = static_cast<UInt8>(value | 0x80);
            ++size;
            value >>= 7;
        }
        data[size] = static_cast<UInt8>(value);
        ++size;
    }
};

class Encoder
{
public:
    /// `size` is above `MIN_SAVING` and at most 8 MiB; the level is 4 to 7, or 260 to 262.
    /// `dst` is where the block goes, from its indicator byte.
    Encoder(const UInt8 * src_, size_t size_, UInt8 * dst, int level_, Scratch & scratch_);

    /// Runs the parser of the level and codes the last chunk.
    void parse();

    /// Codes the literals and completes the block. Returns its size with the indicator byte,
    /// or 0 if it does not save enough.
    size_t finish();

    /// --- What the parsers use ---

    const UInt8 * const src;
    const size_t size;

    /// The parsers take the memory of their tables from it, the encoder the rest of its memory.
    Scratch & scratch;

    StreamBuffers buffers;
    StreamState state;

    /// The literals as differences must save 1 / `delta_divisor` of a chunk to be taken; 0: they are not tried;
    /// -1: they are always taken.
    Int64 delta_divisor = 0;

    /// The matches of at most `MAX_LENGTH` bytes that are longer than their offset are split, so that every chunk
    /// has the flag of no overlaps. (Longer matches have offsets of at least `MAX_LENGTH`, which the flag allows.)
    /// With `budget`, a chunk stops splitting, and has no flag, once the splits have cost it more than its budget.
    bool no_overlap = false;

    /// Codes the streams of the current chunk and starts the next one.
    void endChunk();
    /// Adds the literals, then a match of `length` bytes at `offset`.
    void emitCopyWithLiterals(const UInt8 * literals, size_t count, size_t offset, size_t length);
    /// Adds the literals, then a match of `length` bytes at the offset of the previous match.
    void emitRepeatWithLiterals(const UInt8 * literals, size_t count, size_t length);
    /// Adds a match of `length` bytes at `offset` without literals.
    void emitCopy(size_t offset, size_t length);
    /// The literals after the last operation.
    void emitLastLiterals(const UInt8 * literals, size_t count);
    /// The estimate of the size of the literals in bits when they are coded.
    size_t literalBits(const UInt8 * literals, size_t count);

private:
    /// The tables that `put` chose between.
    enum class Choice : UInt8
    {
        Stored,
        Current,
        NewCodeLengths,
        NewClassLengths,
    };

    /// Where the parts of `memory` are, in bytes from its start.
    struct MemoryLayout
    {
        size_t tables = 0;
        size_t cuts = 0;
        size_t split_costs = 0;
        size_t split_segments = 0;
        size_t tokens = 0;
        size_t literal_lengths = 0;
        size_t offset_symbols = 0;
        size_t escapes = 0;
        size_t raw = 0;
        size_t literals = 0;
        size_t chunk_records = 0;
        size_t literal_records = 0;
        size_t pivco = 0;
        size_t total = 0;

        MemoryLayout(size_t data_size, int level_);
    };

    const int level;

    /// All the memory of the encoder for the block except for the tables of the parsers, in one piece
    /// of the scratch memory whose size depends on the size of the data: the tables of the streams, the streams
    /// of a chunk, the literals, the records, the bounds of the blocks of literals and the memory of the entropy coder.
    const MemoryLayout memory_layout;
    /// The start of the parts. The scratch memory is aligned for `size_t`.
    UInt8 * const memory_start;

    /// The current table of every stream and two tables to try, in `memory`: `current_table` and `spare_table`
    /// index them. The tables are not initialized, as that would be a large part of the time of a small block:
    /// nothing of a table is read before it is set, and `has_table` says which streams have a current one.
    StreamTable * const tables;

    /// The block without its indicator byte, as the reference writes it into a buffer of `out_capacity` bytes:
    /// a block that would not fit fails. `limit` is the largest size of the block that saves enough;
    /// it is negative once the block has failed.
    UInt8 * const out;
    const size_t out_capacity;
    size_t out_size = 0;
    Int64 limit = 0;

    size_t num_chunks = 0;
    /// The literals after the last operation: they are added in `finish`, if the block can still fit.
    const UInt8 * last_literals = nullptr;
    size_t num_last_literals = 0;
    /// Where the literals as differences are in `buffers.literals`: after the plain ones if both are kept,
    /// in their place if only differences are.
    size_t delta_literals = 0;
    /// The end of the literals of the operations, and the start of the literals of the current chunk.
    size_t operation_literals = 0;
    size_t chunk_literals = 0;
    /// The blocks of literals are chosen by their estimated size.
    bool split_literals = false;
    /// If not zero, `put` builds at most one table: code lengths for at least this many values, otherwise lengths
    /// of the classes. (Building tables is most of the time of small blocks.)
    size_t fast_code = 0;
    /// If not zero, `put` stores the literals unless coding saves more than 1 / 2^`literal_save` of their size:
    /// literals that are hardly compressible take the longest to decode for the least gain.
    UInt32 literal_save = 0;
    bool budget = false;
    /// What the splits have cost the current chunk: operations and offsets, compared with operations of 32 bytes.
    Int64 split_cost = 0;
    /// Where the current chunk starts in the data.
    size_t chunk_position = 0;
    /// A reference of a literal stored as a difference in the chunk is closer than `MAX_LENGTH`,
    /// which the flag of no overlaps would raise.
    bool delta_short = false;

    Records chunk_records;
    /// The positions in the literals where plain literals and differences take turns, starting with plain.
    size_t switches[MAX_CHUNKS + 2];
    size_t num_switches = 0;

    /// --- The entropy stage ---

    const Pivco::Encoder pivco;
    UInt8 current_table[STREAM_LITERALS + 1];
    UInt8 spare_table[2];
    bool has_table[STREAM_LITERALS + 1] = {};
    UInt64 histogram[256];
    UInt8 sample[4096];

    [[nodiscard]] bool fits(size_t extra) const { return static_cast<Int64>(out_size + extra) <= limit; }
    void append(const UInt8 * bytes, size_t count);
    void appendReverseVarint(UInt64 value);

    void addLiterals(const UInt8 * literals, size_t count, size_t repeat);
    void addDeltaLiterals(const UInt8 * literals, size_t count, size_t repeat);
    void emitLong(const UInt8 * literals, size_t count, size_t previous_repeat, UInt8 token, size_t length);
    void putOffsetWithBits(size_t offset);
    bool deltaChunk(size_t operations_size);

    void countValues(const UInt8 * values, size_t count, size_t symbols);
    bool take(const StreamTable & table, size_t symbols, size_t extra, size_t & best_bits) const;
    void put(Records & records, size_t layout, const UInt8 * values, size_t count);
    bool literalsFit(Int64 room);
    Int64 sampleSaving(const UInt8 * literals, size_t count, Int64 need);
    size_t literalBlocks(size_t * cuts);
    void splitLiterals(const UInt8 * literals, size_t count, size_t start, size_t * cuts, size_t & num_cuts);
};

/// The parsers: they find the matches and add the operations to the encoder, up to the last literals.
/// The level 4: one table of the hashes of 8 bytes; steps over the data that does not match.
void parseFast(Encoder & encoder);
/// The level 5: one table of the hashes of 6 bytes, matches from 4 bytes.
void parseBlock(Encoder & encoder);
/// The level 6: a table of the hashes of 7 bytes and a table of the hashes of 4 bytes.
void parseBetter(Encoder & encoder);
/// The level 7: two candidates in every entry of two tables, the matches are compared by the estimate
/// of their size in the block.
void parseBest(Encoder & encoder);

}
