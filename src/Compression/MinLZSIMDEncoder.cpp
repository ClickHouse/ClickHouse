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
#include <type_traits>

/** The encoder of the SIMD blocks: the streams of the operations, the entropy stage and the layout of the block.
  * It is a port of `block/simd/encode.rs` of the reference implementation (the `minlz` crate), with the same
  * choices in the same order, so the blocks are the same bytes.
  *
  * What differs is the memory. The reference keeps its buffers, sized for the largest block, in a pool of the thread;
  * here they are sized by the data and are in the scratch memory that the caller gives (see `Scratch`).
  * Nothing of them is read before it is written, so the block depends only on the data and the level.
  */
namespace DB::MinLZ::SIMDBlock
{

namespace
{

/// The bit of the level that asks for the literals stored as differences only.
constexpr int LEVEL_DELTA = 256;

/// The overhead of a pivco block that the levels 4 and 5 assume: they store more of the small streams.
constexpr size_t FAST_BLOCK_BITS = 40 * 8;
/// The fewest values that are smaller coded, at one bit each, than stored.
constexpr size_t MIN_CODED = BLOCK_BITS / 7 + 1;
/// The largest record of a chunk: the flags, five sizes of three bytes and four tables of code lengths.
constexpr size_t MAX_CHUNK_RECORD = 1 + 5 * 3 + 68 + 17 + 88 + 128;
/// The largest record of a block of literals: the size and a table of code lengths.
constexpr size_t MAX_LITERAL_RECORD = 3 + 128;
/// The step of the split of the literals into blocks at the level 7.
constexpr size_t LITERAL_SEGMENT = 8192;
/// The most raw bits of an offset: the offsets are below 2^24.
constexpr size_t MAX_RAW_BITS = 20;

/// The binary logarithm of the number of values of every stream, in 1/256 of a bit, rounded up.
constexpr size_t MAX_ENTROPY[STREAM_LITERALS + 1] = {1815, 1303, 1910, 2048, 2048};

/// log2(1 + i / 256) in 1/256, rounded.
constexpr UInt8 LOG2_FRACTION[256] = {
    0, 1, 3, 4, 6, 7, 9, 10, 11, 13, 14, 16, 17, 18, 20, 21,
    22, 24, 25, 26, 28, 29, 30, 32, 33, 34, 36, 37, 38, 40, 41, 42,
    44, 45, 46, 47, 49, 50, 51, 52, 54, 55, 56, 57, 59, 60, 61, 62,
    63, 65, 66, 67, 68, 69, 71, 72, 73, 74, 75, 77, 78, 79, 80, 81,
    82, 84, 85, 86, 87, 88, 89, 90, 92, 93, 94, 95, 96, 97, 98, 99,
    100, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 116, 117,
    118, 119, 120, 121, 122, 123, 124, 125, 126, 127, 128, 129, 130, 131, 132, 133,
    134, 135, 136, 137, 138, 139, 140, 141, 142, 143, 144, 145, 146, 147, 148, 149,
    150, 151, 152, 153, 154, 155, 155, 156, 157, 158, 159, 160, 161, 162, 163, 164,
    165, 166, 167, 168, 169, 169, 170, 171, 172, 173, 174, 175, 176, 177, 178, 178,
    179, 180, 181, 182, 183, 184, 185, 185, 186, 187, 188, 189, 190, 191, 192, 192,
    193, 194, 195, 196, 197, 198, 198, 199, 200, 201, 202, 203, 203, 204, 205, 206,
    207, 208, 208, 209, 210, 211, 212, 212, 213, 214, 215, 216, 216, 217, 218, 219,
    220, 220, 221, 222, 223, 224, 224, 225, 226, 227, 228, 228, 229, 230, 231, 231,
    232, 233, 234, 234, 235, 236, 237, 238, 238, 239, 240, 241, 241, 242, 243, 244,
    244, 245, 246, 247, 247, 248, 249, 249, 250, 251, 252, 252, 253, 254, 255, 255,
};

/// log2(x) in 1/256 for x > 0, from the upper 9 bits of x.
ALWAYS_INLINE size_t log2Fixed(UInt64 x)
{
    size_t exponent = static_cast<size_t>(std::bit_width(x)) - 1;
    return (exponent << 8) + LOG2_FRACTION[((x << (63 - exponent)) >> 55) & 0xFF];
}

/// The sum of count * log2(count) over the counts, in 1/256 of a bit.
ALWAYS_INLINE Int64 sumOfLogs(const UInt64 * histogram, size_t symbols)
{
    Int64 sum = 0;
    for (size_t value = 0; value < symbols; ++value)
    {
        UInt64 count = histogram[value];
        if (count > 1)
            sum += static_cast<Int64>(count * log2Fixed(count));
    }
    return sum;
}

/// The estimate of the size in bits of a block of `count` literals with this histogram: stored, or its entropy
/// plus the overhead of a block with a new table of about 16 bytes. (The entropy is cheaper than building tables.)
size_t literalBlockBits(const UInt64 * histogram, size_t count)
{
    if (count < MIN_CODED)
        return 8 * count;
    Int64 entropy = static_cast<Int64>(count * log2Fixed(count)) - sumOfLogs(histogram, 256);
    return std::min(8 * count, static_cast<size_t>(std::max<Int64>(entropy >> 8, 0)) + BLOCK_BITS + TABLE_BITS + 16 * 8);
}

/// A lower bound of the entropy in bits of `count` values with these counts. `log2Fixed` is within -1.88 and +0.5
/// of 256 * log2, so the sum as `literalBlockBits` computes it is at most 2.38 * count above 256 times the entropy.
size_t entropyBits(const UInt64 * histogram, size_t symbols, size_t count)
{
    Int64 entropy = static_cast<Int64>(count * log2Fixed(count)) - static_cast<Int64>((5 * count + 1) / 2) - sumOfLogs(histogram, symbols);
    return static_cast<size_t>(std::max<Int64>(entropy, 0) >> 8);
}

/// The split cost that a chunk of this many operations allows with the budget. Data of short runs can take several
/// times the operations when its matches are split, and fill more chunks than a block has.
Int64 splitBudget(size_t num_tokens)
{
    return static_cast<Int64>(64 + num_tokens / 32);
}

/// The lengths of an optimal complete prefix code for the weights of `count` items (at most 24) with
/// `lengths[i] <= limits[i]`, by the package-merge algorithm. The items of the weight 0 get no code,
/// but a code has at least two lengths.
void limitedLengths(const UInt64 * weights, const UInt8 * limits, UInt8 * lengths, size_t count)
{
    memset(lengths, 0, count);
    UInt8 symbols[24];
    size_t n = 0;
    UInt8 max_limit = 0;
    for (size_t i = 0; i < count; ++i)
    {
        if (weights[i] > 0)
        {
            symbols[n] = static_cast<UInt8>(i);
            ++n;
            max_limit = std::max(max_limit, limits[i]);
        }
    }

    if (n < 2)
    {
        for (size_t i = 0; i < count; ++i)
        {
            if (weights[i] > 0 || n < 2)
            {
                if (weights[i] == 0)
                    ++n;
                lengths[i] = 1;
            }
        }
        return;
    }

    /// A stable sort by the weight.
    for (size_t i = 1; i < n; ++i)
        for (size_t j = i; j > 0 && weights[symbols[j]] < weights[symbols[j - 1]]; --j)
            std::swap(symbols[j], symbols[j - 1]);

    /// `items` has the symbol of every item of a level, or -1 for a package of two items of the level below.
    /// The items that are selected at a level are the first ones, and so are the items that their packages select
    /// below. A level has at most 24 symbols and half as many packages as the level below has items: at most 48.
    Int8 items[Pivco::MAX_CODE_LENGTH + 1][48] = {};
    UInt64 previous[48];
    UInt64 current[48];
    size_t num_previous = 0;
    for (size_t level = max_limit; level >= 1; --level)
    {
        Int8 * level_items = items[level];
        size_t num_current = 0;
        size_t i = 0;
        size_t j = 0;
        while (true)
        {
            while (i < n && limits[symbols[i]] < level)
                ++i;
            if (i < n && (j == num_previous || weights[symbols[i]] <= previous[j]))
            {
                level_items[num_current] = static_cast<Int8>(symbols[i]);
                current[num_current] = weights[symbols[i]];
                ++num_current;
                ++i;
            }
            else if (j < num_previous)
            {
                level_items[num_current] = -1;
                current[num_current] = previous[j];
                ++num_current;
                ++j;
            }
            else
                break;
        }
        num_previous = 0;
        for (size_t pair = 0; pair + 1 < num_current; pair += 2)
        {
            previous[num_previous] = current[pair] + current[pair + 1];
            ++num_previous;
        }
    }

    size_t level = 1;
    size_t selected = 2 * n - 2;
    while (selected > 0)
    {
        chassert(level <= Pivco::MAX_CODE_LENGTH);
        size_t packages = 0;
        for (size_t i = 0; i < selected; ++i)
        {
            Int8 item = items[level][i];
            if (item < 0)
                ++packages;
            else
                ++lengths[item];
        }
        selected = 2 * packages;
        ++level;
    }
}

/// The lengths of the classes of the tokens for the counts: 14 lengths of the groups of the code of the match
/// length, 4 of the flags for the codes 0 to 31 and 4 for the codes 32 and 33; and the code lengths that they give.
/// Returns the number of the lengths of the classes.
size_t tokenClassLengths(const UInt64 * histogram, UInt8 * class_lengths, UInt8 * lengths)
{
    constexpr size_t GROUPS = 14;
    constexpr size_t TOKENS = 2 * CODE_LENGTHS_BYTES[STREAM_TOKENS];
    constexpr UInt8 LONGEST = Pivco::MAX_CODE_LENGTH;
    const Layout & groups = LAYOUTS[STREAM_TOKENS];

    UInt64 weights[GROUPS] = {};
    UInt64 flag_weights[2][4] = {};
    for (size_t token = 0; token < TOKENS; ++token)
    {
        weights[groups.class_of[token >> 2]] += histogram[token];
        flag_weights[token >> 7][token & 3] += histogram[token];
    }

    UInt8 flags[2][4];
    UInt8 longest_flag[2];
    constexpr UInt8 FLAG_LIMITS[4] = {3, 3, 3, 3};
    for (size_t i = 0; i < 2; ++i)
    {
        limitedLengths(flag_weights[i], FLAG_LIMITS, flags[i], 4);
        longest_flag[i] = *std::max_element(flags[i], flags[i] + 4);
    }

    UInt8 limits[GROUPS];
    memset(limits, LONGEST, sizeof(limits));
    for (size_t code = 0; code < TOKENS / 4; ++code)
    {
        size_t group = groups.class_of[code];
        limits[group] = std::min(limits[group], static_cast<UInt8>(LONGEST - groups.length_in_class[code] - longest_flag[code >> 5]));
    }
    limitedLengths(weights, limits, class_lengths, GROUPS);
    memcpy(class_lengths + GROUPS, flags[0], 4);
    memcpy(class_lengths + GROUPS + 4, flags[1], 4);

    memset(lengths, 0, 256);
    for (size_t token = 0; token < TOKENS; ++token)
    {
        size_t code = token >> 2;
        UInt8 group_length = class_lengths[groups.class_of[code]];
        UInt8 flag_length = flags[code >> 5][token & 3];
        if (group_length != 0 && flag_length != 0)
            lengths[token] = static_cast<UInt8>(group_length + groups.length_in_class[code] + flag_length);
    }
    return GROUPS + 8;
}

}


bool StreamTable::cost(const UInt64 * histogram, size_t symbols, size_t & bits) const
{
    UInt64 sum = 0;
    bool all_coded = true;
    for (size_t value = 0; value < symbols; ++value)
    {
        UInt64 count = histogram[value];
        sum += count * lengths[value];
        all_coded &= count == 0 || lengths[value] != 0;
    }
    bits = sum;
    return all_coded;
}

void StreamTable::setCodeLengths(size_t stream, const UInt64 * histogram)
{
    size_t symbols = 2 * CODE_LENGTHS_BYTES[stream];
    [[maybe_unused]] bool has_values = Pivco::buildLengths(histogram, symbols, lengths);
    chassert(has_values);
    mode = MODE_CODE_LENGTHS;
    setSerialized(lengths, symbols);
}

void StreamTable::setClassLengths(size_t layout_index, const UInt64 * histogram, size_t symbols)
{
    UInt8 class_lengths[24] = {};
    size_t num_classes = 0;
    if (layout_index == STREAM_TOKENS)
    {
        num_classes = tokenClassLengths(histogram, class_lengths, lengths);
    }
    else
    {
        const Layout & layout = LAYOUTS[layout_index];
        UInt64 weights[24] = {};
        UInt8 limits[24] = {};
        for (size_t value = 0; value < symbols; ++value)
        {
            UInt8 c = layout.class_of[value];
            if (c != 0xFF)
            {
                weights[c] += histogram[value];
                limits[c] = std::max(limits[c], layout.length_in_class[value]);
            }
        }
        num_classes = layout.num_classes;
        for (size_t c = 0; c < num_classes; ++c)
            limits[c] = static_cast<UInt8>(Pivco::MAX_CODE_LENGTH - limits[c]);
        limitedLengths(weights, limits, class_lengths, num_classes);

        memset(lengths, 0, sizeof(lengths));
        for (size_t value = 0; value < symbols; ++value)
        {
            UInt8 c = layout.class_of[value];
            if (c != 0xFF && class_lengths[c] != 0)
                lengths[value] = static_cast<UInt8>(class_lengths[c] + layout.length_in_class[value]);
        }
    }
    mode = layout_index == STREAM_DELTA ? MODE_DELTA_LENGTHS : MODE_CLASS_LENGTHS;
    setSerialized(class_lengths, num_classes);
}

/// Four bits per length, the lower half of a byte first.
void StreamTable::setSerialized(const UInt8 * values, size_t count)
{
    serialized_size = (count + 1) / 2;
    memset(serialized, 0, serialized_size);
    for (size_t i = 0; i < count; ++i)
        serialized[i / 2] |= static_cast<UInt8>(values[i] << (4 * (i & 1)));
}


namespace
{

/// The most operations that a chunk of a block of `size` bytes can have: a chunk has not more operations than bytes
/// (the only operation without bytes is added when the chunk has more bytes than operations, see `emitLong`).
size_t maxOperations(size_t size)
{
    return std::min(size, CHUNK_OPERATIONS);
}

/// The most chunks that are coded: a full chunk has `CHUNK_OPERATIONS` bytes at least, and the block fails
/// after `MAX_CHUNKS`.
size_t maxChunks(size_t size)
{
    return std::min(size / CHUNK_OPERATIONS + 1, MAX_CHUNKS);
}

size_t rawSize(size_t operations)
{
    /// `putBits` stores four bytes at the place of the bits that are not full, and `endChunk` up to four more.
    return (operations * MAX_RAW_BITS + 7) / 8 + 16;
}

/// The level 7 keeps the plain literals and the differences, and chooses the blocks of the literals by their size.
bool isBestLevel(int level)
{
    return (level & ~LEVEL_DELTA) > 6;
}

/// The most segments of `LITERAL_SEGMENT` in a run of literals of one kind.
size_t maxSplitSegments(size_t size)
{
    return size / LITERAL_SEGMENT + 1;
}

/// The current table of every stream, and two to try.
constexpr size_t NUM_TABLES = STREAM_LITERALS + 3;

/// The tables are in memory that is not initialized, with its other parts: they need no constructor and
/// no destructor, and are aligned as the start of the memory is.
static_assert(std::is_aggregate_v<StreamTable> && std::is_trivially_destructible_v<StreamTable>);
static_assert(alignof(StreamTable) <= alignof(size_t) && sizeof(StreamTable) % alignof(size_t) == 0);

}


Encoder::MemoryLayout::MemoryLayout(size_t data_size, int level_)
{
    const bool best = isBestLevel(level_);
    const size_t operations = maxOperations(data_size);
    const size_t chunks = maxChunks(data_size);
    /// A run of literals of one kind has a block for every `LITERAL_SEGMENT` at most when the blocks are chosen
    /// by size, or for every `Pivco::MAX_BLOCK_SIZE`, and one more; there is a run for every chunk at most,
    /// and two more; and the bounds are one more than the blocks.
    const size_t max_cuts = data_size / (best ? LITERAL_SEGMENT : Pivco::MAX_BLOCK_SIZE) + (chunks + 2) + 2;
    const size_t num_split_segments = best ? maxSplitSegments(data_size) : 0;

    size_t offset = 0;
    auto take = [&](size_t bytes)
    {
        const size_t at = offset;
        offset += bytes;
        return at;
    };
    /// The parts of `StreamTable`, `size_t` and `UInt32` first: they are aligned.
    tables = take(NUM_TABLES * sizeof(StreamTable));
    cuts = take(max_cuts * sizeof(size_t));
    split_costs = take(best ? (2 * num_split_segments + 2) * sizeof(size_t) : 0);
    split_segments = take(num_split_segments * 256 * sizeof(UInt32));
    tokens = take(operations);
    literal_lengths = take(operations);
    offset_symbols = take(operations);
    /// An operation can have two: of its literals and of its match.
    escapes = take(2 * operations);
    raw = take(rawSize(operations));
    literals = take(best ? 2 * data_size : data_size);
    chunk_records = take(chunks * MAX_CHUNK_RECORD);
    literal_records = take(max_cuts * MAX_LITERAL_RECORD);
    pivco = take(Pivco::Encoder::scratchSize(data_size));
    total = offset;
}


/// The arrays of the encoder are not initialized: each of them is written before it is read, and filling them
/// for every block is a part of the time of a small block.
Encoder::Encoder(const UInt8 * src_, size_t size_, UInt8 * dst, int level_, Scratch & scratch_) // NOLINT(cppcoreguidelines-pro-type-member-init)
    : src(src_)
    , size(size_)
    , scratch(scratch_)
    , level(level_)
    , memory_layout(size_, level_)
    , memory_start(scratch.get(Scratch::STREAMS, memory_layout.total))
    , tables(reinterpret_cast<StreamTable *>(memory_start + memory_layout.tables))
    , out(dst + 1)
    /// The reference gives its encoder a buffer of the size of the data plus one byte after the indicator byte.
    , out_capacity(size_ + 1)
    /// The values of a stream of a chunk and of a block of literals are not more than the bytes of the data.
    , pivco(memory_start + memory_layout.pivco, size_)
{
    chassert(size > MIN_SAVING);

    const Int64 delta = (level & LEVEL_DELTA) ? -1 : 0;
    /// The saving that the level asks for, on top of `MIN_SAVING`.
    size_t saving = 0;
    switch (level & ~LEVEL_DELTA)
    {
        case 4:
            fast_code = 1;
            literal_save = 4;
            /// The flag of no overlaps raises the references of the differences, so a chunk with them
            /// could not drop it.
            if (delta == 0)
            {
                no_overlap = true;
                budget = true;
            }
            delta_divisor = delta;
            saving = size >> 3;
            break;
        case 5:
            fast_code = 4096;
            literal_save = 5;
            delta_divisor = delta;
            saving = size >> 5;
            break;
        case 6:
            delta_divisor = delta;
            saving = size >> 5;
            break;
        default:
            delta_divisor = 256;
            split_literals = true;
            break;
    }

    buffers.tokens = memory_start + memory_layout.tokens;
    buffers.literal_lengths = memory_start + memory_layout.literal_lengths;
    buffers.offset_symbols = memory_start + memory_layout.offset_symbols;
    buffers.escapes = memory_start + memory_layout.escapes;
    buffers.raw = memory_start + memory_layout.raw;
    buffers.literals = memory_start + memory_layout.literals;
    if (delta_divisor > 0)
        delta_literals = size;
    chunk_records.data = memory_start + memory_layout.chunk_records;

    for (size_t stream = 0; stream <= STREAM_LITERALS; ++stream)
        current_table[stream] = static_cast<UInt8>(stream);
    spare_table[0] = STREAM_LITERALS + 1;
    spare_table[1] = STREAM_LITERALS + 2;

    limit = static_cast<Int64>(size) - static_cast<Int64>(std::max(MIN_SAVING, saving));
    /// The header: the type of the block above the 24 bits of the size (always four bytes), then the flags.
    UInt64 header = (BLOCK_TYPE << 24) | size;
    while (header >= 0x80)
    {
        out[out_size] = static_cast<UInt8>(header | 0x80);
        ++out_size;
        header >>= 7;
    }
    out[out_size] = static_cast<UInt8>(header);
    ++out_size;
    out[out_size] = CHUNK_LIMIT;
    ++out_size;
}

void Encoder::parse()
{
    switch (level & ~LEVEL_DELTA)
    {
        case 4:
            parseFast(*this);
            break;
        case 5:
            parseBlock(*this);
            break;
        case 6:
            parseBetter(*this);
            break;
        default:
            parseBest(*this);
            break;
    }
    if (state.num_tokens > 0)
        endChunk();
    chassert(state.position == size);
}

void Encoder::append(const UInt8 * bytes, size_t count)
{
    if (count > out_capacity - out_size)
    {
        limit = -1;
        return;
    }
    memcpy(out + out_size, bytes, count);
    out_size += count;
}

void Encoder::appendReverseVarint(UInt64 value)
{
    UInt8 bytes[10];
    size_t count = 0;
    while (value >= 0x80)
    {
        bytes[count] = static_cast<UInt8>(value | 0x80);
        ++count;
        value >>= 7;
    }
    bytes[count] = static_cast<UInt8>(value);
    ++count;
    std::reverse(bytes, bytes + count);
    append(bytes, count);
}

void Encoder::emitLastLiterals(const UInt8 * literals, size_t count)
{
    last_literals = literals;
    num_last_literals = count;
    state.position += count;
}

ALWAYS_INLINE void Encoder::putOffsetWithBits(size_t offset)
{
    putBits(state, buffers, putOffset(state, buffers, offset));
}

/// Plain literals, or, with differences, both kinds, for an operation whose repeat offset was `repeat`.
ALWAYS_INLINE void Encoder::addLiterals(const UInt8 * literals, size_t count, size_t repeat)
{
    if (delta_divisor != 0)
    {
        addDeltaLiterals(literals, count, repeat);
    }
    else
    {
        /// The literals are not after their place in the data, so they fit in the buffer of the size of the data.
        memcpy(buffers.literals + state.num_literals, literals, count);
        state.num_literals += count;
    }
}

void Encoder::emitCopyWithLiterals(const UInt8 * literals, size_t count, size_t offset, size_t length)
{
    while (count > MAX_LONG_LENGTH)
    {
        emitLong(literals, MAX_LONG_LENGTH, state.repeat, 1, 0);
        literals += MAX_LONG_LENGTH;
        count -= MAX_LONG_LENGTH;
    }

    const size_t previous = state.repeat;
    state.repeat = offset;
    putOffsetWithBits(offset);
    if (count > MAX_LENGTH || length > MAX_LENGTH || (no_overlap && offset < length))
    {
        emitLong(literals, count, previous, 0, length);
        return;
    }

    UInt8 token = 0;
    if (count != 0)
    {
        token = 2;
        buffers.literal_lengths[state.num_literal_lengths] = static_cast<UInt8>(count);
        ++state.num_literal_lengths;
        addLiterals(literals, count, previous);
        state.position += count;
    }
    state.overlap |= offset < length;
    buffers.tokens[state.num_tokens] = static_cast<UInt8>(token | (length << 2));
    ++state.num_tokens;
    state.position += length;
    if (state.num_tokens == CHUNK_OPERATIONS)
        endChunk();
}

void Encoder::emitRepeatWithLiterals(const UInt8 * literals, size_t count, size_t length)
{
    while (count > MAX_LONG_LENGTH)
    {
        emitLong(literals, MAX_LONG_LENGTH, state.repeat, 1, 0);
        literals += MAX_LONG_LENGTH;
        count -= MAX_LONG_LENGTH;
    }

    if (count > MAX_LENGTH || length > MAX_LENGTH || (no_overlap && state.repeat < length))
    {
        emitLong(literals, count, state.repeat, 1, length);
        return;
    }

    UInt8 token = 1;
    if (count != 0)
    {
        token |= 2;
        buffers.literal_lengths[state.num_literal_lengths] = static_cast<UInt8>(count);
        ++state.num_literal_lengths;
        addLiterals(literals, count, state.repeat);
        state.position += count;
    }
    state.overlap |= state.repeat < length;
    buffers.tokens[state.num_tokens] = static_cast<UInt8>(token | (length << 2));
    ++state.num_tokens;
    state.position += length;
    if (state.num_tokens == CHUNK_OPERATIONS)
        endChunk();
}

void Encoder::emitCopy(size_t offset, size_t length)
{
    chassert(state.position > 0);
    state.repeat = offset;
    putOffsetWithBits(offset);
    emitLong(nullptr, 0, 0, 0, length);
}

/// Adds an operation with the literals (at most `MAX_LONG_LENGTH`) and a match of `length` bytes at the repeat
/// offset, as more operations if one cannot hold it. `token` is the repeat bit of the operation, and
/// `previous_repeat` is the repeat offset before it. The offset of the match is already added.
void Encoder::emitLong(const UInt8 * literals, size_t count, size_t previous_repeat, UInt8 token, size_t length)
{
    if (count != 0)
    {
        size_t code = count;
        token |= 2;
        if (code > MAX_LENGTH)
        {
            buffers.escapes[state.num_escapes] = static_cast<UInt8>(code - MAX_LENGTH - 1);
            ++state.num_escapes;
            code = MAX_LENGTH + 1;
        }
        buffers.literal_lengths[state.num_literal_lengths] = static_cast<UInt8>(code);
        ++state.num_literal_lengths;
        addLiterals(literals, count, previous_repeat);
        state.position += count;
    }

    size_t step = MAX_LENGTH;
    bool split = false;
    const size_t offset = state.repeat;
    if (state.repeat >= MAX_LENGTH)
    {
        step = MAX_LONG_LENGTH;
    }
    else if (no_overlap && length != 0)
    {
        if (budget && split_cost > splitBudget(state.num_tokens))
        {
            no_overlap = false;
        }
        else
        {
            step = state.repeat;
            split = true;
        }
    }

    Int64 cost = -static_cast<Int64>((length + MAX_LENGTH - 1) / MAX_LENGTH);
    while (true)
    {
        size_t piece = std::min(length, step);
        if (piece > MAX_LENGTH)
        {
            buffers.escapes[state.num_escapes] = static_cast<UInt8>(piece - MAX_LENGTH - 1);
            ++state.num_escapes;
            token |= static_cast<UInt8>((MAX_LENGTH + 1) << 2);
        }
        else
        {
            token |= static_cast<UInt8>(piece << 2);
            state.overlap |= state.repeat < piece;
        }
        buffers.tokens[state.num_tokens] = token;
        ++state.num_tokens;
        state.position += piece;
        length -= piece;
        ++cost;
        if (state.num_tokens == CHUNK_OPERATIONS)
            endChunk();

        if (length == 0)
        {
            if (split)
            {
                /// The parsers go on with the offset of the match as the repeat offset, as they do without
                /// the split: they find most matches of short runs by it. An operation of no bytes sets it,
                /// if the chunk has more bytes than operations (a chunk must not have less). Otherwise the parsers
                /// take the multiple.
                if (state.repeat != offset && state.position - chunk_position > state.num_tokens)
                {
                    putOffsetWithBits(offset);
                    state.repeat = offset;
                    buffers.tokens[state.num_tokens] = 0;
                    ++state.num_tokens;
                    cost += 2;
                    if (state.num_tokens == CHUNK_OPERATIONS)
                        endChunk();
                }
                split_cost += cost;
            }
            return;
        }

        token = 1;
        if (split && step < MAX_LENGTH && step < length)
        {
            /// The data repeats with the period of the offset and there are at least two periods of it now,
            /// so twice the offset matches too.
            state.repeat *= 2;
            putOffsetWithBits(state.repeat);
            token = 0;
            step = state.repeat;
            ++cost;
            if (step >= MAX_LENGTH)
                step = MAX_LONG_LENGTH;
        }
        else if (step == MAX_LENGTH && no_overlap && state.num_tokens == 0)
        {
            /// There are 32 bytes of the period now, so its first multiple from 32 matches too, in operations
            /// of up to 288 bytes. A chunk that the budget stopped splitting has ended inside the match,
            /// and the next one, which splits, continues it so.
            state.repeat *= (MAX_LENGTH + state.repeat - 1) / state.repeat;
            putOffsetWithBits(state.repeat);
            token = 0;
            step = MAX_LONG_LENGTH;
            split = no_overlap;
        }
    }
}

/// Adds the literals, and the same literals as differences, for an operation at `state.position`
/// whose repeat offset was `repeat`.
void Encoder::addDeltaLiterals(const UInt8 * literals, size_t count, size_t repeat)
{
    const size_t start = state.num_literals;
    memcpy(buffers.literals + start, literals, count);
    state.num_literals += count;
    operation_literals = state.num_literals;

    UInt8 * differences = buffers.literals + delta_literals + start;
    if (delta_divisor > 0)
        memcpy(differences, literals, count);

    /// The flag of no overlaps raises the references to 32 bytes back, so a chunk whose references are closer
    /// cannot have it.
    size_t reference = std::min(repeat, state.position);
    const size_t raised = std::min(std::max(repeat, MAX_LENGTH), state.position);
    if (no_overlap)
        reference = raised;
    else if (reference != raised)
        delta_short = true;
    if (reference == 0)
        return;

    /// Only the first 32 literals of an operation are differences. The references are before the position.
    const size_t num_differences = std::min(count, MAX_LENGTH);
    const UInt8 * from = src + state.position - reference;
    if (reference >= MAX_LENGTH)
    {
        for (size_t i = 0; i < num_differences; ++i)
            differences[i] = static_cast<UInt8>(differences[i] - from[i]);
        return;
    }
    for (size_t i = 0; i < num_differences; ++i)
        differences[i] = static_cast<UInt8>(differences[i] - from[i % reference]);
}

void Encoder::endChunk()
{
    while (state.num_bits > 0)
    {
        buffers.raw[state.num_raw] = static_cast<UInt8>(state.bits);
        ++state.num_raw;
        state.bits >>= 8;
        state.num_bits = state.num_bits > 8 ? state.num_bits - 8 : 0;
    }
    state.bits = 0;

    /// The operations of the parsers are four bytes on average at least, so 8 MiB fit into `MAX_CHUNKS` chunks.
    /// If not, the block fails.
    ++num_chunks;
    if (num_chunks > MAX_CHUNKS)
        limit = -1;

    /// A block that is too large already fails, so nothing more is coded.
    if (fits(chunk_records.size))
    {
        UInt8 flags = 0;
        if (!state.overlap && (delta_divisor >= 0 || !delta_short))
            flags = 2;
        if (delta_divisor < 0)
            flags |= 1;

        const size_t record = chunk_records.size;
        const size_t size_before = out_size + chunk_records.size;
        chunk_records.data[chunk_records.size] = flags;
        ++chunk_records.size;
        put(chunk_records, STREAM_TOKENS, buffers.tokens, state.num_tokens);
        put(chunk_records, STREAM_LITERAL_LENGTHS, buffers.literal_lengths, state.num_literal_lengths);
        put(chunk_records, STREAM_OFFSET_SYMBOLS, buffers.offset_symbols, state.num_offsets);
        put(chunk_records, STREAM_ESCAPES, buffers.escapes, state.num_escapes);
        if (out_capacity - out_size < state.num_raw)
        {
            limit = -1;
        }
        else
        {
            append(buffers.raw, state.num_raw);
            chunk_records.appendVarint(static_cast<UInt64>(state.num_raw) << 3);
        }
        if (delta_divisor > 0 && deltaChunk(out_size + chunk_records.size - size_before))
        {
            chunk_records.data[record] |= 1;
            if (delta_short)
                chunk_records.data[record] &= static_cast<UInt8>(~2);
        }
    }

    state.num_tokens = 0;
    state.num_literal_lengths = 0;
    state.num_offsets = 0;
    state.num_escapes = 0;
    state.num_raw = 0;
    state.overlap = false;
    delta_short = false;
    split_cost = 0;
    no_overlap = no_overlap || budget;
    chunk_position = state.position;
}

size_t Encoder::finish()
{
    if (!fits(chunk_records.size))
        return 0;

    /// On data that is not compressible, coding the literals takes most of the time, only for the block to fail.
    const Int64 room = limit - static_cast<Int64>(out_size + chunk_records.size);
    if (delta_divisor <= 0 && !literalsFit(room))
        return 0;

    if (num_last_literals != 0)
    {
        memcpy(buffers.literals + state.num_literals, last_literals, num_last_literals);
        state.num_literals += num_last_literals;
    }

    if (chunk_records.size != 0)
    {
        append(chunk_records.data, chunk_records.size);
        appendReverseVarint(chunk_records.size);
    }
    /// The section of the operations starts after the four bytes of the size and the flags.
    const size_t operations_size = out_size - 5;

    /// Plain literals and differences are in separate blocks. The literals after the operations are plain.
    if (num_switches & 1)
    {
        switches[num_switches] = operation_literals;
        ++num_switches;
    }
    switches[num_switches] = state.num_literals;
    ++num_switches;

    size_t * const cuts = reinterpret_cast<size_t *>(memory_start + memory_layout.cuts);
    const size_t num_cuts = literalBlocks(cuts);

    Records literal_records;
    literal_records.data = memory_start + memory_layout.literal_records;

    size_t run = 0;
    for (size_t i = 0; i + 1 < num_cuts; ++i)
    {
        /// A block is inside one run.
        while (switches[run] <= cuts[i])
            ++run;
        const bool differences = (run & 1) || delta_divisor < 0;
        const UInt8 * values = buffers.literals + (differences ? delta_literals : 0) + cuts[i];
        put(literal_records, differences ? STREAM_DELTA : STREAM_LITERALS, values, cuts[i + 1] - cuts[i]);
        if (!fits(literal_records.size))
            return 0;
    }

    append(literal_records.data, literal_records.size);
    appendReverseVarint(literal_records.size);
    appendReverseVarint(operations_size);
    if (static_cast<Int64>(out_size) > limit)
        return 0;
    /// With the indicator byte.
    return out_size + 1;
}

size_t Encoder::literalBits(const UInt8 * literals, size_t count)
{
    countValues(literals, count, 256);
    StreamTable & table = tables[spare_table[0]];
    table.setCodeLengths(STREAM_LITERALS, histogram);
    size_t bits = 0;
    table.cost(histogram, 256, bits);
    return bits;
}

/// Whether the literals, with the last ones, can fit into `room` bytes.
bool Encoder::literalsFit(Int64 room)
{
    Int64 need = static_cast<Int64>(state.num_literals + num_last_literals) - room;
    if (need <= 0)
        return true;
    need = sampleSaving(buffers.literals, state.num_literals, need);
    return sampleSaving(last_literals, num_last_literals, need) <= 0;
}

/// `need` less the bytes that coding the literals in blocks of up to `Pivco::MAX_BLOCK_SIZE` saves, by the entropy
/// of 16 samples of 256 bytes spread over every block. It stops when the need is met, as no block is larger coded
/// than stored. The entropy of the samples is lower than of the block on average, so literals that would fit
/// rarely fail.
Int64 Encoder::sampleSaving(const UInt8 * literals, size_t count, Int64 need)
{
    constexpr size_t RUNS = 16;
    constexpr size_t RUN = sizeof(sample) / RUNS;
    while (count != 0 && need > 0)
    {
        const size_t block = std::min(count, Pivco::MAX_BLOCK_SIZE);
        const UInt8 * values = literals;
        size_t num_values = block;
        if (block > sizeof(sample))
        {
            /// One histogram of all the samples is faster than one for every sample.
            for (size_t i = 0; i < RUNS; ++i)
                memcpy(sample + i * RUN, literals + i * (block - RUN) / (RUNS - 1), RUN);
            values = sample;
            num_values = sizeof(sample);
        }
        memset(histogram, 0, sizeof(histogram));
        pivco.histogram(histogram, values, num_values);
        const size_t bits = entropyBits(histogram, 256, num_values) * block / num_values;
        need -= static_cast<Int64>(block) - static_cast<Int64>(bits / 8);
        literals += block;
        count -= block;
    }
    return need;
}

/// Whether the current chunk, with `operations_size` bytes of operations, takes its literals as differences:
/// when they are estimated to save 1 / `delta_divisor` of the chunk. Records where the kind of the literals changes.
bool Encoder::deltaChunk(size_t operations_size)
{
    const size_t start = chunk_literals;
    chunk_literals = operation_literals;
    if (start == operation_literals)
        return false;

    const Int64 plain = static_cast<Int64>(literalBits(buffers.literals + start, operation_literals - start));
    const Int64 differences = static_cast<Int64>(literalBits(buffers.literals + delta_literals + start, operation_literals - start));
    const bool take_differences = plain - differences > (plain + 8 * static_cast<Int64>(operations_size)) / delta_divisor;
    if (take_differences != ((num_switches & 1) == 1))
    {
        switches[num_switches] = start;
        ++num_switches;
    }
    return take_differences;
}

/// Sets the first `symbols` counts to the counts of the values, which are all below `symbols`.
ALWAYS_INLINE void Encoder::countValues(const UInt8 * values, size_t count, size_t symbols)
{
    memset(histogram, 0, symbols * sizeof(histogram[0]));
    pivco.histogram(histogram, values, count);
}

/// Whether the table codes the counted values, with `extra` bits, in less than `best_bits` bits,
/// which becomes that number then.
ALWAYS_INLINE bool Encoder::take(const StreamTable & table, size_t symbols, size_t extra, size_t & best_bits) const
{
    size_t bits = 0;
    if (!table.cost(histogram, symbols, bits) || bits + extra >= best_bits)
        return false;
    best_bits = bits + extra;
    return true;
}

/// Appends the values of a stream to the block and their entry to the records. `layout` is the stream,
/// or `STREAM_DELTA` for literals as differences. Takes the smallest of the values as they are, the current table
/// of the stream and new tables for the values (see `literal_save` and `fast_code` for what limits the choice).
/// If the values do not fit, the block fails.
void Encoder::put(Records & records, size_t layout, const UInt8 * values, size_t count)
{
    const size_t stream = std::min(layout, STREAM_LITERALS);
    /// The values of the stream are below this.
    const size_t symbols = 2 * CODE_LENGTHS_BYTES[stream];
    /// The coded values must take less bytes than this.
    size_t size_limit = count;
    if (stream == STREAM_LITERALS && literal_save > 0)
        size_limit -= count >> literal_save;

    Choice best = Choice::Stored;
    size_t best_bits = 8 * size_limit;
    const size_t block_bits = fast_code != 0 ? FAST_BLOCK_BITS : BLOCK_BITS;
    /// The escapes of a chunk can be more than a pivco block holds.
    if (count > block_bits / 7 && count <= Pivco::MAX_BLOCK_SIZE)
    {
        countValues(values, count, symbols);
        if (has_table[stream] && take(tables[current_table[stream]], symbols, block_bits, best_bits))
            best = Choice::Current;

        if (fast_code == 0 || best == Choice::Stored)
        {
            /// No prefix code is shorter than the entropy of the values, so a new table that cannot win
            /// with it is not built. The entropy is at most `MAX_ENTROPY` per value, so it is computed
            /// only when it can rule a table out.
            size_t lower_bound = TABLE_BITS + block_bits;
            if (lower_bound < best_bits
                && best_bits <= lower_bound + ((count * MAX_ENTROPY[stream] + 255) >> 8) + 8 * CODE_LENGTHS_BYTES[stream])
                lower_bound += entropyBits(histogram, symbols, count);

            if (count >= fast_code && lower_bound + 8 * CODE_LENGTHS_BYTES[stream] < best_bits)
            {
                StreamTable & table = tables[spare_table[0]];
                table.setCodeLengths(stream, histogram);
                if (take(table, symbols, TABLE_BITS + 8 * table.serialized_size + block_bits, best_bits))
                    best = Choice::NewCodeLengths;
            }
            if ((fast_code == 0 || count < fast_code) && lower_bound + 8 * CLASS_LENGTHS_BYTES[layout] < best_bits)
            {
                StreamTable & table = tables[spare_table[1]];
                table.setClassLengths(layout, histogram, symbols);
                if (take(table, symbols, TABLE_BITS + 8 * table.serialized_size + block_bits, best_bits))
                    best = Choice::NewClassLengths;
            }
        }
    }

    const size_t room = out_capacity - out_size;
    if (best != Choice::Stored)
    {
        const size_t spare = best == Choice::NewClassLengths ? 1 : 0;
        StreamTable & table = tables[best == Choice::Current ? current_table[stream] : spare_table[spare]];
        size_t mode = MODE_CURRENT;
        size_t table_size = 0;
        if (best != Choice::Current)
        {
            mode = table.mode;
            table_size = table.serialized_size;
            /// The tree of a table is built only when the table is used.
            [[maybe_unused]] bool valid = table.tree.setLengths(table.lengths);
            chassert(valid);
        }

        /// Only the tokens and the blocks of literals store the number of their values.
        const size_t header = (stream == STREAM_TOKENS || stream == STREAM_LITERALS) ? 2 : 0;
        const auto block_size = table.tree.blockSize(histogram, symbols);
        if (block_size && header + *block_size <= room && header + *block_size + table_size < size_limit)
        {
            const size_t stored_size = header + *block_size;
            UInt8 * to = out + out_size;
            if (header)
                unalignedStoreLittleEndian<UInt16>(to, static_cast<UInt16>(count));
            if (pivco.encode(to + header, *block_size, values, count, table.tree))
            {
                records.appendVarint((stored_size << 3) | mode);
                out_size += stored_size;
                if (best != Choice::Current)
                {
                    records.append(table.serialized, table_size);
                    /// The table becomes the current one of the stream, and the previous one is free to build in.
                    std::swap(current_table[stream], spare_table[spare]);
                    has_table[stream] = true;
                }
                return;
            }
        }
    }

    if (room < count)
    {
        limit = -1;
        return;
    }
    append(values, count);
    records.appendVarint(static_cast<UInt64>(count) << 3);
}

/// The bounds of the blocks of literals of the runs that end at `switches`, from 0, into `cuts`; returns their
/// number. The run `i` has plain literals if `i` is even and differences otherwise. When the blocks are chosen
/// by size, they are on the bounds of `LITERAL_SEGMENT` of each run, for the smallest estimated size.
/// Otherwise, or if that takes more than `MAX_LITERAL_BLOCKS` blocks, the blocks of a run are equal.
size_t Encoder::literalBlocks(size_t * cuts)
{
    size_t num_cuts = 0;
    cuts[num_cuts] = 0;
    ++num_cuts;
    if (split_literals)
    {
        size_t start = 0;
        for (size_t i = 0; i < num_switches; ++i)
        {
            const size_t end = switches[i];
            const UInt8 * literals = buffers.literals + ((i & 1) ? delta_literals : 0) + start;
            splitLiterals(literals, end - start, start, cuts, num_cuts);
            start = end;
        }
        /// A run of n literals takes up to n / `LITERAL_SEGMENT` blocks, rounded up, so the runs that end
        /// in the middle of a segment can take a few more than `MAX_LITERAL_BLOCKS`. Equal blocks are fewer
        /// than 8 MiB / 65535 plus one per run: there are at most `MAX_CHUNKS` + 1 runs with literals.
        if (num_cuts <= MAX_LITERAL_BLOCKS + 1)
            return num_cuts;
        num_cuts = 1;
    }

    size_t start = 0;
    for (size_t i = 0; i < num_switches; ++i)
    {
        const size_t end = switches[i];
        if (end > start)
        {
            const size_t parts = (end - start + Pivco::MAX_BLOCK_SIZE - 1) / Pivco::MAX_BLOCK_SIZE;
            const size_t block = (end - start + parts - 1) / parts;
            for (size_t cut = start + block; cut < end; cut += block)
            {
                cuts[num_cuts] = cut;
                ++num_cuts;
            }
            cuts[num_cuts] = end;
            ++num_cuts;
        }
        start = end;
    }
    return num_cuts;
}

/// Adds the ends of the blocks of the `count` literals, which start at `start` in the block, on the bounds
/// of `LITERAL_SEGMENT`, chosen for the smallest estimated size.
void Encoder::splitLiterals(const UInt8 * literals, size_t count, size_t start, size_t * cuts, size_t & num_cuts)
{
    const size_t num_segments = (count + LITERAL_SEGMENT - 1) / LITERAL_SEGMENT;
    chassert(num_segments <= maxSplitSegments(size));
    /// The histograms of the segments, and two numbers for every segment and two more.
    UInt32 * const segments = reinterpret_cast<UInt32 *>(memory_start + memory_layout.split_segments);
    size_t * const costs = reinterpret_cast<size_t *>(memory_start + memory_layout.split_costs);
    memset(segments, 0, num_segments * 256 * sizeof(UInt32));
    for (size_t i = 0; i < num_segments; ++i)
    {
        UInt32 * segment = segments + i * 256;
        const size_t end = std::min(count, (i + 1) * LITERAL_SEGMENT);
        for (size_t j = i * LITERAL_SEGMENT; j < end; ++j)
            ++segment[literals[j]];
    }

    /// `cost[i]` is the smallest size of the first `i` segments, and `from[i]` is where its last block starts.
    /// A block is at most `Pivco::MAX_BLOCK_SIZE` literals: 7 segments.
    constexpr size_t MAX_SEGMENTS_IN_BLOCK = Pivco::MAX_BLOCK_SIZE / LITERAL_SEGMENT;
    size_t * cost = costs;
    size_t * from = costs + num_segments + 1;
    cost[0] = 0;
    for (size_t i = 1; i <= num_segments; ++i)
    {
        cost[i] = SIZE_MAX;
        UInt64 block_histogram[256] = {};
        const size_t first = i > MAX_SEGMENTS_IN_BLOCK ? i - MAX_SEGMENTS_IN_BLOCK : 0;
        for (size_t next = i; next > first; --next)
        {
            const size_t j = next - 1;
            const UInt32 * segment = segments + j * 256;
            for (size_t value = 0; value < 256; ++value)
                block_histogram[value] += segment[value];
            /// An entry is about three bytes.
            const size_t block = std::min(i * LITERAL_SEGMENT, count) - j * LITERAL_SEGMENT;
            const size_t c = cost[j] + 3 * 8 + literalBlockBits(block_histogram, block);
            if (c < cost[i])
            {
                cost[i] = c;
                from[i] = j;
            }
        }
    }

    const size_t first_cut = num_cuts;
    for (size_t i = num_segments; i > 0; i = from[i])
    {
        cuts[num_cuts] = start + std::min(i * LITERAL_SEGMENT, count);
        ++num_cuts;
    }
    std::reverse(cuts + first_cut, cuts + num_cuts);
}


size_t compress(const UInt8 * src, size_t size, UInt8 * dst, int level, Scratch & scratch)
{
    /// No block this small saves `MIN_SAVING` bytes, and the parsers load 8 bytes at the position 1.
    if (size <= MIN_SAVING)
        return 0;

    dst[0] = 0;
    Encoder encoder(src, size, dst, level, scratch);
    encoder.parse();
    return encoder.finish();
}

}
