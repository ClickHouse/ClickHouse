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

#include <optional>

/** The entropy coder of the SIMD blocks of MinLZ: "pivco" ("pivoted coding") Huffman blocks,
  * see https://github.com/minio/minlz/blob/main/SPEC_PIVCO.md
  *
  * A block codes 1 to 65535 byte values with a Huffman code whose lengths are at most 11 bits.
  * Instead of one sequence of codes, the block stores a bitmap for every internal node of the coding tree:
  * the left or right turn of every value that passes through the node. A subtree whose leaves are all at one depth
  * is stored as codes of that many bits instead. The decoder merges the children of every node from the bottom up,
  * and each merge is a loop over a bitmap that has no dependency on the previous values, so it works on
  * many values at once with vector instructions.
  *
  * The method is PivCo-Huffman by Marcin Zukowski (https://github.com/MarcinZukowski/pivco-huffman).
  * This implementation follows the one of the `minlz` crate (https://github.com/minio/minlz-rs).
  */

namespace DB::MinLZ::Pivco
{

/// The largest number of values in one block: the counts in the block are 16 bits.
constexpr size_t MAX_BLOCK_SIZE = 65535;

/// The longest code.
constexpr size_t MAX_CODE_LENGTH = 11;

/// The size of the table from ranks to values with its padding: the vector kernels load up to 64 bytes at any rank.
constexpr size_t RANK_TO_VALUE_SIZE = 256 + 64;

/// The kinds of the records of the coding tree.
/// An internal node with two coded children.
constexpr UInt8 KIND_FULL = 0;
/// A subtree of 2^D leaves at one depth, stored as codes of D bits.
constexpr UInt8 KIND_FLAT = 1;
/// A node with two leaves.
constexpr UInt8 KIND_BOTH = 2;
/// A node whose left child is a leaf.
constexpr UInt8 KIND_LEAF_LEFT = 3;

/// A record of the coding tree. The records are in pre-order: the left child of a node, when it has a record,
/// is the next one. Leaves have no records.
struct Record
{
    /// The kind in the lower two bits, the depth D of a flat subtree (2 to 8) above them.
    UInt8 op = 0;
    /// `KIND_FULL`, `KIND_LEAF_LEFT`, `KIND_BOTH`: the largest rank of the left subtree (larger ranks go right).
    /// `KIND_FLAT`: the first rank of the subtree.
    UInt8 param = 0;
    /// The distance to the record of the right child for `KIND_FULL`, 1 for `KIND_LEAF_LEFT`, otherwise 0.
    UInt8 right = 0;

    [[nodiscard]] UInt8 kind() const { return op & 3; }
    [[nodiscard]] UInt8 flatDepth() const { return op >> 2; }
};

/// The code lengths and the coding tree derived from them.
/// The tree is a function of the lengths only, so the encoder and the decoder agree on it.
/// The ranks number the leaves of the tree from left to right.
struct Table
{
    UInt8 lengths[256] = {};
    /// From a value to its rank; 0xFF for the values without a code when there are less than 256 ranks.
    UInt8 value_to_rank[256] = {};
    /// From a rank to its value, padded with zeros.
    UInt8 rank_to_value[RANK_TO_VALUE_SIZE] = {};
    /// The records of the tree in pre-order.
    Record records[255];
    /// Zero if the table is not built.
    UInt16 num_records = 0;
    /// The number of leaves; 2 for a table of a single value.
    UInt16 num_ranks = 0;

    /// Builds the table from 256 code lengths. They must be at most `MAX_CODE_LENGTH` and form a complete prefix code,
    /// or there is a single value with any length from 1 to `MAX_CODE_LENGTH`.
    /// Returns false, and leaves the table not built, if they are not.
    bool setLengths(const UInt8 * lengths_);

    [[nodiscard]] bool valid() const { return num_records != 0; }

    /// The size of the block that codes the values with these counts (`size` counts of the values from 0, at most 256,
    /// with a sum from 1 to `MAX_BLOCK_SIZE`). No result if the table is not built or a counted value has no code.
    [[nodiscard]] std::optional<size_t> blockSize(const UInt64 * histogram, size_t size) const;

private:
    bool build();
    [[nodiscard]] size_t nodeSize(const UInt64 * cumulative, size_t record, size_t low, size_t high) const;
};

/// The code lengths (at most `MAX_CODE_LENGTH`) of a Huffman code for the values from 0 to `size - 1` (at most 256
/// of them) with these counts, written to the 256 bytes of `lengths`: zero for the values that are not counted.
/// A single counted value gets the length 1. Returns false, with all lengths zero, if every count is zero.
/// The lengths are the ones of the reference implementation: every rule for equal counts is the same.
bool buildLengths(const UInt64 * histogram, size_t size, UInt8 * lengths);

/// Writes blocks, and counts values for the tables.
class Encoder
{
public:
    /// The size of the scratch memory for blocks of up to `max_count` values: about 12.4 bytes per value.
    static size_t scratchSize(size_t max_count);

    /// `scratch_` is memory of `scratchSize(max_count_)` bytes for the time of every `encode` and `histogram`:
    /// the function that encodes a block of data allocates it once for all the streams, together with its other
    /// buffers. Nothing is kept there between the calls, and two threads must not use one encoder.
    /// `max_count_` is the largest number of values that `encode` will be given.
    Encoder(UInt8 * scratch_, size_t max_count_);

    /// Adds the number of the bytes of every value in [src, src + size) to the 256 counts.
    /// `size` is not limited by `max_count_`. It may write to the scratch memory.
    void histogram(UInt64 * counts, const UInt8 * src, size_t size) const;

    /// Writes the block that codes the `count` values at `src` (from 1 to `max_count_`) with `table` to `dst`.
    /// `dst_size` must be exactly `table.blockSize` of the counts of the values: the block has no other size.
    /// Returns false, and the content of `dst` is unspecified, if the table is not built or a value has no code.
    bool encode(UInt8 * dst, size_t dst_size, const UInt8 * src, size_t count, const Table & table) const;

private:
    /// The memory of the kernels: the ranks of the values, the ranks that go right at every node on the way
    /// down the tree, and the bitmaps of the nodes that wait for their children.
    UInt8 * scratch;
    size_t max_count;
};

/// The size of the scratch memory that `decode` needs for a block of `count` values:
/// the values of the nodes of the coding tree (see MinLZPivcoDecoder.cpp).
constexpr size_t decoderScratchSize(size_t count) { return 2 * count + 128; }

/// Decodes the block [src, src + src_size), coded with `table`, into exactly `count` values at `dst`.
/// Returns false unless the range is exactly one valid block of `count` values (1 to `MAX_BLOCK_SIZE`)
/// and the table is built. In that case the content of `dst` is unspecified.
/// Reads only the block and the table, writes only [dst, dst + count) and the scratch memory, which has
/// `decoderScratchSize(count)` bytes or more and does not have to be initialized.
bool decode(UInt8 * dst, size_t count, const UInt8 * src, size_t src_size, const Table & table, UInt8 * scratch);

}
