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

#include <Compression/MinLZPivco.h>

#include <base/defines.h>
#include <base/unaligned.h>

#include <bit>
#include <cstring>

namespace DB::MinLZ::Pivco
{

bool Table::setLengths(const UInt8 * lengths_)
{
    num_records = 0;

    /// `build` reads the lengths as 4 bits.
    UInt64 combined = 0;
    for (size_t i = 0; i < 256; i += 8)
        combined |= unalignedLoadLittleEndian<UInt64>(lengths_ + i);
    if (combined & 0xF0F0F0F0F0F0F0F0ULL)
        return false;

    memcpy(lengths, lengths_, sizeof(lengths));
    return build();
}

std::optional<size_t> Table::blockSize(const UInt64 * histogram, size_t size) const
{
    if (!valid())
        return {};

    /// Every record codes a range of ranks, so the prefix sums of the counts by rank give the number of values
    /// of every node.
    UInt64 cumulative[257] = {};
    for (size_t value = 0; value < size; ++value)
    {
        if (histogram[value])
        {
            if (!lengths[value])
                return {};
            cumulative[value_to_rank[value] + 1] += histogram[value];
        }
    }
    for (size_t rank = 1; rank <= num_ranks; ++rank)
        cumulative[rank] += cumulative[rank - 1];

    return nodeSize(cumulative, 0, 0, num_ranks);
}

/// The size of what the encoder writes for a record that codes the ranks from `low` to `high - 1`.
size_t Table::nodeSize(const UInt64 * cumulative, size_t record, size_t low, size_t high) const
{
    size_t count = cumulative[high] - cumulative[low];
    if (!count)
        return 0;

    const Record & r = records[record];
    size_t bitmap = (count + 7) >> 3;
    switch (r.kind())
    {
        case KIND_FLAT:
            return (count * r.flatDepth() + 7) >> 3;
        case KIND_BOTH:
            return bitmap;
        case KIND_LEAF_LEFT:
            return 2 + bitmap + nodeSize(cumulative, record + 1, low + 1, high);
        default:
        {
            size_t middle = static_cast<size_t>(r.param) + 1;
            return 2 + bitmap + nodeSize(cumulative, record + 1, low, middle) + nodeSize(cumulative, record + r.right, middle, high);
        }
    }
}

/// The tree. For every length, the values of that length in ascending order are split into groups by the set bits
/// of their number, the largest group first: a group of 2^b values of the length L is a subtree at the depth L - b
/// with all its leaves at one depth. The groups in the order of their depth (and, at one depth, of their length)
/// take the places of a canonical code from left to right.
bool Table::build()
{
    /// The values are counted and placed in 8 interleaved segments of the range of values: neighboring values
    /// often have the same length, and every update of a counter or of a cursor waits for the previous one
    /// of its segment and length. The tables are built for every chunk of a block, so it matters.
    constexpr size_t SEGMENT = 32;
    const UInt8 * l = lengths;

    alignas(8) UInt8 histogram[8][16] = {};
    for (size_t i = 0; i < SEGMENT; ++i)
    {
        ++histogram[0][l[i] & 15];
        ++histogram[1][l[SEGMENT + i] & 15];
        ++histogram[2][l[2 * SEGMENT + i] & 15];
        ++histogram[3][l[3 * SEGMENT + i] & 15];
        ++histogram[4][l[4 * SEGMENT + i] & 15];
        ++histogram[5][l[5 * SEGMENT + i] & 15];
        ++histogram[6][l[6 * SEGMENT + i] & 15];
        ++histogram[7][l[7 * SEGMENT + i] & 15];
    }

    UInt16 count[MAX_CODE_LENGTH + 1] = {};
    /// The first item of every length.
    alignas(8) UInt8 base[16] = {};
    size_t num_values = 0;
    size_t kraft = 0;
    for (size_t length = 1; length <= MAX_CODE_LENGTH; ++length)
    {
        size_t c = 0;
        for (const auto & segment : histogram)
            c += segment[length];
        base[length] = static_cast<UInt8>(num_values);
        count[length] = static_cast<UInt16>(c);
        num_values += c;
        kraft += c << (MAX_CODE_LENGTH - length);
    }
    size_t zeros = 0;
    for (const auto & segment : histogram)
        zeros += segment[0];

    /// Lengths from 12 to 15.
    if (num_values + zeros != 256)
        return false;
    if (num_values == 0)
        return false;
    /// The code of more than one value has to be complete. It is checked before the cursors: 256 values of the lengths
    /// up to 7 (never a complete code) would carry out of the 64-bit word in the additions below.
    if (num_values != 1 && kraft != (1U << MAX_CODE_LENGTH))
        return false;

    /// The cursors into `items`, where the values are ordered by the length and then by the value, and the values
    /// without a code are the last. The cursors of a segment are `base` plus the counts of the previous segments,
    /// added as bytes inside 64-bit words. A cursor reaches 256, and carries into the cursor of the next length,
    /// only when no value of this segment or a later one has its length and no value is longer, so only the cursors
    /// that are not used go wrong. The lowest byte sums the counts of the values without a code (at most 224);
    /// their cursors are kept apart. The words are little-endian on every CPU: the cursor of a length is the byte
    /// of the word with that number, and a carry goes to the cursor of the next length.
    alignas(8) UInt8 cursors[8][16];
    UInt64 low = unalignedLoadLittleEndian<UInt64>(base);
    UInt64 high = unalignedLoadLittleEndian<UInt64>(base + 8);
    UInt8 unused = static_cast<UInt8>(num_values);
    for (size_t segment = 0; segment < 8; ++segment)
    {
        unalignedStoreLittleEndian<UInt64>(cursors[segment], low);
        unalignedStoreLittleEndian<UInt64>(cursors[segment] + 8, high);
        cursors[segment][0] = unused;
        unused = static_cast<UInt8>(unused + histogram[segment][0]);
        low += unalignedLoadLittleEndian<UInt64>(histogram[segment]);
        high += unalignedLoadLittleEndian<UInt64>(histogram[segment] + 8);
    }

    UInt8 items[256];
    for (size_t i = 0; i < SEGMENT; ++i)
    {
        size_t a = l[i] & 15;
        size_t b = l[SEGMENT + i] & 15;
        size_t c = l[2 * SEGMENT + i] & 15;
        size_t d = l[3 * SEGMENT + i] & 15;
        /// One load of every cursor: the compiler would load it again after the store to `items`.
        UInt8 pa = cursors[0][a];
        UInt8 pb = cursors[1][b];
        UInt8 pc = cursors[2][c];
        UInt8 pd = cursors[3][d];
        items[pa] = static_cast<UInt8>(i);
        items[pb] = static_cast<UInt8>(SEGMENT + i);
        items[pc] = static_cast<UInt8>(2 * SEGMENT + i);
        items[pd] = static_cast<UInt8>(3 * SEGMENT + i);
        cursors[0][a] = static_cast<UInt8>(pa + 1);
        cursors[1][b] = static_cast<UInt8>(pb + 1);
        cursors[2][c] = static_cast<UInt8>(pc + 1);
        cursors[3][d] = static_cast<UInt8>(pd + 1);

        a = l[4 * SEGMENT + i] & 15;
        b = l[5 * SEGMENT + i] & 15;
        c = l[6 * SEGMENT + i] & 15;
        d = l[7 * SEGMENT + i] & 15;
        pa = cursors[4][a];
        pb = cursors[5][b];
        pc = cursors[6][c];
        pd = cursors[7][d];
        items[pa] = static_cast<UInt8>(4 * SEGMENT + i);
        items[pb] = static_cast<UInt8>(5 * SEGMENT + i);
        items[pc] = static_cast<UInt8>(6 * SEGMENT + i);
        items[pd] = static_cast<UInt8>(7 * SEGMENT + i);
        cursors[4][a] = static_cast<UInt8>(pa + 1);
        cursors[5][b] = static_cast<UInt8>(pb + 1);
        cursors[6][c] = static_cast<UInt8>(pc + 1);
        cursors[7][d] = static_cast<UInt8>(pd + 1);
    }

    memset(value_to_rank, 0xFF, sizeof(value_to_rank));

    if (num_values == 1)
    {
        /// A single value: a node with two leaves of the same value, and its bitmap is all zeros.
        UInt8 value = items[0];
        records[0] = Record{.op = KIND_BOTH, .param = 0, .right = 0};
        memset(rank_to_value, 0, sizeof(rank_to_value));
        rank_to_value[0] = value;
        rank_to_value[1] = value;
        value_to_rank[value] = 0;
        num_ranks = 2;
        num_records = 1;
        return true;
    }

    /// A group of 2^`bit` values of one length, the root of its subtree is at `depth`.
    struct Group
    {
        UInt8 depth;
        UInt8 bit;
        /// The first of its values in `items`.
        UInt8 index;
    };

    /// A count of at most 256 has at most 8 set bits.
    Group groups[MAX_CODE_LENGTH * 8];
    size_t num_groups = 0;
    size_t index = 0;
    for (size_t length = 1; length <= MAX_CODE_LENGTH; ++length)
    {
        UInt32 c = count[length];
        while (c)
        {
            /// A complete code has at most 2^length values of a length, so `bit` is not above `length`.
            UInt32 bit = 31 - std::countl_zero(c);
            groups[num_groups] = Group{.depth = static_cast<UInt8>(length - bit), .bit = static_cast<UInt8>(bit), .index = static_cast<UInt8>(index)};
            ++num_groups;
            index += 1U << bit;
            c &= ~(1U << bit);
        }
    }

    /// A stable sort by the depth; the groups are nearly sorted already.
    for (size_t i = 1; i < num_groups; ++i)
    {
        Group x = groups[i];
        size_t j = i;
        while (j > 0 && groups[j - 1].depth > x.depth)
        {
            groups[j] = groups[j - 1];
            --j;
        }
        groups[j] = x;
    }

    /// An internal node that waits for its right child.
    struct Open
    {
        size_t self = 0;
        size_t left_rank = 0;
        size_t right_record = 0;
        size_t right_rank = 0;
        UInt8 depth = 0;
        bool has_right = false;
    };

    /// A walk in pre-order over the groups sorted by the depth. The code is complete, so the next group
    /// is never above the current node, the stack is never deeper than the longest code, and it is empty at the end.
    Open stack[MAX_CODE_LENGTH];
    size_t stack_size = 0;
    size_t num = 0;
    size_t rank = 0;
    UInt8 depth = 0;
    for (size_t i = 0; i < num_groups; ++i)
    {
        const Group & group = groups[i];
        while (depth < group.depth)
        {
            chassert(stack_size < MAX_CODE_LENGTH);
            stack[stack_size] = Open{.self = num, .left_rank = rank, .depth = depth};
            ++stack_size;
            ++num;
            ++depth;
        }

        if (group.bit == 0)
        {
            /// A leaf has no record.
            UInt8 value = items[group.index];
            rank_to_value[rank] = value;
            value_to_rank[value] = static_cast<UInt8>(rank);
            ++rank;
        }
        else
        {
            UInt8 op = group.bit > 1 ? static_cast<UInt8>(KIND_FLAT | (group.bit << 2)) : KIND_BOTH;
            records[num] = Record{.op = op, .param = static_cast<UInt8>(rank), .right = 0};
            ++num;
            size_t size = size_t(1) << group.bit;
            const UInt8 * values = items + group.index;
            memcpy(rank_to_value + rank, values, size);
            for (size_t j = 0; j < size; ++j)
                value_to_rank[values[j]] = static_cast<UInt8>(rank + j);
            rank += size;
        }

        while (stack_size > 0)
        {
            Open & open = stack[stack_size - 1];
            if (!open.has_right)
            {
                open.has_right = true;
                open.right_record = num;
                open.right_rank = rank;
                depth = static_cast<UInt8>(open.depth + 1);
                break;
            }
            /// Only a left child can be a lone leaf: the only group of one value at a depth is of the length equal
            /// to the depth, and it is the first one among the groups of that depth.
            UInt8 op = (open.right_record == open.self + 1 && open.right_rank == open.left_rank + 1) ? KIND_LEAF_LEFT : KIND_FULL;
            records[open.self] = Record{
                .op = op, .param = static_cast<UInt8>(open.right_rank - 1), .right = static_cast<UInt8>(open.right_record - open.self)};
            --stack_size;
        }
    }

    chassert(stack_size == 0 && rank <= 256 && num <= 255);
    memset(rank_to_value + rank, 0, sizeof(rank_to_value) - rank);
    num_ranks = static_cast<UInt16>(rank);
    num_records = static_cast<UInt16>(num);
    return true;
}

}
