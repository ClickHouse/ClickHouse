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

#include <base/types.h>

#include <algorithm>
#include <array>
#include <bit>

/** The SIMD blocks of MinLZ (the block type 1): what the encoder and the decoder share.
  * See https://github.com/minio/minlz/blob/main/SPEC_SIMD.md
  *
  * A SIMD block keeps the operations of the LZ77 stage and the literals in separate streams
  * (tokens, literal lengths, offset symbols, escapes, raw bits of the offsets, literals),
  * and every stream of bytes is coded with Huffman codes in pivco blocks (see MinLZPivco.h).
  * The streams are laid out so that both the entropy decoder and the loop that runs the operations
  * work without a dependency on the bytes that were just decoded.
  *
  * "SIMD" is the name of the block type in the specification.
  */

namespace DB::MinLZ
{
class Scratch;
}

namespace DB::MinLZ::SIMDBlock
{

/// The block type in the upper bits of the size in the header (0 is a classic block).
constexpr UInt64 BLOCK_TYPE = 1;
/// The encoded block must be at least this much smaller than the data.
constexpr size_t MIN_SAVING = 64;
/// The most operations in a chunk: the chunk limit 6, which is what a pivco block holds.
constexpr size_t MAX_CHUNK = 65535;
/// The most chunks in a block.
constexpr size_t MAX_CHUNKS = 128;
/// The most blocks of literals in a block.
constexpr size_t MAX_LITERAL_BLOCKS = 1024;
/// The longest match and the longest run of literals that need no escape byte, less one:
/// the length code 33 means 33 plus an escape byte.
constexpr size_t MAX_LENGTH = 32;

/// The streams of a chunk in the order of their entries, then the literals.
/// `STREAM_DELTA` is only a layout of classes, for the literals stored as differences.
constexpr size_t STREAM_TOKENS = 0;
constexpr size_t STREAM_LITERAL_LENGTHS = 1;
constexpr size_t STREAM_OFFSET_SYMBOLS = 2;
constexpr size_t STREAM_ESCAPES = 3;
constexpr size_t STREAM_LITERALS = 4;
constexpr size_t STREAM_DELTA = 5;

/// The modes of an entry (the lower three bits of its varint).
constexpr size_t MODE_STORED = 0;
/// A pivco block with the current table of the stream.
constexpr size_t MODE_CURRENT = 1;
/// A new table as code lengths, then a pivco block.
constexpr size_t MODE_CODE_LENGTHS = 2;
/// A new table as lengths of the classes, then a pivco block.
constexpr size_t MODE_CLASS_LENGTHS = 3;
/// A new table as lengths of the classes of the delta layout, then a pivco block. Literals only.
constexpr size_t MODE_DELTA_LENGTHS = 4;

/// The number of code lengths (4 bits each, two in a byte) in a table of code lengths of each stream, in bytes.
constexpr size_t CODE_LENGTHS_BYTES[5] = {68, 17, 88, 128, 128};
/// The size of a table of class lengths of each stream and of the delta layout.
constexpr size_t CLASS_LENGTHS_BYTES[6] = {11, 6, 12, 8, 7, 5};

/// The base of each offset symbol in the lower 24 bits and the number of its raw bits in the upper byte.
/// The symbol 0 and the symbols above 175 are not valid; the table has the offset 1 for them.
constexpr std::array<UInt32, 256> OFFSET_TABLE = []
{
    std::array<UInt32, 256> table{};
    for (UInt32 symbol = 0; symbol < 256; ++symbol)
    {
        if (symbol == 0 || symbol > 175)
        {
            table[symbol] = 1;
        }
        else if (symbol < 16)
        {
            table[symbol] = symbol;
        }
        else
        {
            UInt32 bits = (symbol + 16) >> 3;
            UInt32 mantissa = (symbol + 16) & 7;
            table[symbol] = ((8 + mantissa) << (bits - 3)) | ((bits - 3) << 24);
        }
    }
    return table;
}();

/// A layout of classes: a table of class lengths gives one length to every class, and the code length of a value
/// is the length of its class plus the length of the value inside the class.
struct Layout
{
    /// The class of every value; 0xFF for the values outside of the range of the stream.
    std::array<UInt8, 256> class_of{};
    /// The length of the code of every value inside its class.
    std::array<UInt8, 256> length_in_class{};
    /// The number of classes.
    size_t num_classes = 0;
};

namespace detail
{

constexpr size_t bitWidth(size_t x)
{
    return static_cast<size_t>(std::bit_width(x));
}

/// The class of a value, given the last value of every class.
template <size_t N>
constexpr size_t classByBounds(const std::array<UInt8, N> & last, size_t value)
{
    size_t c = 0;
    while (last[c] < value)
        ++c;
    return c;
}

constexpr size_t classOfLiteral(UInt8 b)
{
    if (b == 0)
        return 0;
    if (b == '\t' || b == '\n' || b == '\r')
        return 1;
    if (b < ' ' || b == 0x7f)
        return 2;
    if (b == ' ')
        return 3;
    if (b >= '0' && b <= '9')
        return 4;
    if (b == 'a' || b == 'e' || b == 'i' || b == 'n' || b == 'o' || b == 'r' || b == 's' || b == 't')
        return 5;
    if (b >= 'a' && b <= 'z')
        return 6;
    if (b >= 'A' && b <= 'Z')
        return 7;
    if (b == '"' || b == ',' || b == '-' || b == '.' || b == '/' || b == ':' || b == '_')
        return 8;
    if (b < 0x7f)
        return 9;
    if (b < 0xc0)
        return 10;
    if (b >= 0xc2 && b <= 0xf4)
        return 11;
    return 12;
}

constexpr size_t classOf(size_t stream, size_t value)
{
    switch (stream)
    {
        case STREAM_TOKENS:
            /// The classes of the tokens are the groups of the match length code.
            return classByBounds(std::array<UInt8, 14>{0, 3, 4, 5, 6, 7, 8, 10, 12, 16, 24, 31, 32, 33}, value);
        case STREAM_LITERAL_LENGTHS:
            return classByBounds(std::array<UInt8, 11>{1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 33}, value);
        case STREAM_OFFSET_SYMBOLS:
            return value < 16 ? bitWidth(value) - 1 : (value + 16) >> 3;
        case STREAM_ESCAPES:
            return classByBounds(std::array<UInt8, 16>{0, 1, 2, 4, 6, 10, 14, 22, 30, 46, 62, 94, 126, 190, 254, 255}, value);
        case STREAM_LITERALS:
            return classOfLiteral(static_cast<UInt8>(value));
        default:
            /// The delta layout: by the magnitude of the difference.
            return value == 128 ? 8 : bitWidth(value < 256 - value ? value : 256 - value);
    }
}

/// The layout of the values from `low` to `high` of a stream. Inside a class, the values are in ascending order
/// and have a complete code of k or k + 1 bits.
constexpr Layout makeLayout(size_t stream, size_t low, size_t high)
{
    Layout layout;
    for (auto & c : layout.class_of)
        c = 0xFF;

    size_t count[24] = {};
    size_t index[24] = {};
    for (size_t value = low; value <= high; ++value)
    {
        size_t c = classOf(stream, value);
        layout.class_of[value] = static_cast<UInt8>(c);
        ++count[c];
        layout.num_classes = std::max(layout.num_classes, c + 1);
    }
    for (size_t value = low; value <= high; ++value)
    {
        size_t c = layout.class_of[value];
        size_t k = bitWidth(count[c]) - 1;
        layout.length_in_class[value] = static_cast<UInt8>(k);
        if (index[c] >= (size_t(1) << (k + 1)) - count[c])
            ++layout.length_in_class[value];
        ++index[c];
    }
    return layout;
}

}

/// The layouts of classes by stream. The numbers of classes are 14, 11, 24, 16, 13, 9.
inline constexpr Layout LAYOUTS[6] = {
    detail::makeLayout(STREAM_TOKENS, 0, 33),
    detail::makeLayout(STREAM_LITERAL_LENGTHS, 1, 33),
    detail::makeLayout(STREAM_OFFSET_SYMBOLS, 1, 175),
    detail::makeLayout(STREAM_ESCAPES, 0, 255),
    detail::makeLayout(STREAM_LITERALS, 0, 255),
    detail::makeLayout(STREAM_DELTA, 0, 255),
};

static_assert(LAYOUTS[0].num_classes == 14 && LAYOUTS[1].num_classes == 11 && LAYOUTS[2].num_classes == 24);
static_assert(LAYOUTS[3].num_classes == 16 && LAYOUTS[4].num_classes == 13 && LAYOUTS[5].num_classes == 9);
static_assert(OFFSET_TABLE[16] == (16 | (1U << 24)) && OFFSET_TABLE[24] == (32 | (2U << 24)));
static_assert((OFFSET_TABLE[175] & 0xFFFFFF) == 15728640);

/// Reads the varint that is written backwards and ends at `end` (its first byte is the last byte of the range).
/// Returns its size, or 0 if there is no valid varint in [begin, end).
inline size_t readReverseVarint(const UInt8 * begin, const UInt8 * end, UInt64 & value)
{
    constexpr size_t MAX_VARINT_SIZE = 10;
    const size_t available = std::min(static_cast<size_t>(end - begin), MAX_VARINT_SIZE);

    UInt64 x = 0;
    UInt32 shift = 0;
    for (size_t i = 0; i < available; ++i)
    {
        UInt8 c = end[-1 - static_cast<ptrdiff_t>(i)];
        if (c < 0x80)
        {
            if (i == MAX_VARINT_SIZE - 1 && c > 1)
                return 0;
            value = x | (static_cast<UInt64>(c) << shift);
            return i + 1;
        }
        x |= static_cast<UInt64>(c & 0x7F) << shift;
        shift += 7;
    }
    return 0;
}

/// Encodes the data as a SIMD block with its header (the indicator byte 0, then the varint with the size and
/// the block type) at the level from 4 to 7. `dst` must have room for `maxCompressedSize(size)` bytes.
/// Returns the size of the block, or 0 if the block would not be at least `MIN_SAVING` bytes smaller than the data
/// (the caller stores the data in another way then). The working memory is taken from `scratch`.
size_t compress(const UInt8 * src, size_t size, UInt8 * dst, int level, Scratch & scratch);

/// Decodes a SIMD block: [src, src + src_size) is the block from its flags byte (after the header),
/// and the block must decode to exactly `dst_size` bytes. Returns false if the block is not valid.
/// Never reads outside of the source and never writes outside of [dst, dst + dst_size).
/// The working memory is taken from `scratch`.
bool decompress(const UInt8 * src, size_t src_size, UInt8 * dst, size_t dst_size, Scratch & scratch);

}
