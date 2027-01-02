#pragma once

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/PackedTreeSize.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <span>
#include <type_traits>
#include <utility>

/** A static index of boxes for the queries "which boxes intersect this box" and "which pairs of the boxes intersect":
  * an R-tree packed bottom-up in the order of a Hilbert curve through the centers of the boxes. It is built once
  * from all boxes and lives in flat arrays.
  * It is used by the noding (the envelopes of the monotone chains), by the snap-rounding (the hot pixels) and
  * by the overlay graph (the envelopes of rings and of segments).
  */

namespace DB::Geo
{

namespace PackedBoxTreeDetail
{

/// The Hilbert curve bit by bit, for a grid of `2^bits x 2^bits` cells: the position of the cell `(x, y)`
/// on the curve. Going down a level, the rest of the curve is the same curve, maybe with `x` and `y` swapped
/// and maybe with both of them complemented; `transform` gets these two flags (1 and 2) of the levels below.
constexpr UInt32 hilbertBitwise(UInt32 x, UInt32 y, UInt32 bits, UInt32 & transform)
{
    const UInt32 mask = (1U << bits) - 1;
    UInt32 d = 0;
    transform = 0;
    for (UInt32 s = 1U << (bits - 1); s != 0; s >>= 1)
    {
        const UInt32 rx = (x & s) != 0;
        const UInt32 ry = (y & s) != 0;
        d += s * s * ((3 * rx) ^ ry);
        if (ry == 0)
        {
            if (rx == 1)
            {
                x = mask - x;
                y = mask - y;
                transform ^= 2;
            }
            std::swap(x, y);
            transform ^= 1;
        }
    }
    return d;
}

/// The curve of four levels for every transform of the levels above: the entry for `transform * 256 + x * 16 + y`
/// is the position (8 bits) and the transform of the levels below (2 bits).
inline constexpr std::array<UInt16, 1024> hilbert_steps = []
{
    std::array<UInt16, 1024> steps{};
    for (UInt32 transform = 0; transform < 4; ++transform)
    {
        for (UInt32 x = 0; x < 16; ++x)
        {
            for (UInt32 y = 0; y < 16; ++y)
            {
                UInt32 tx = (transform & 2) ? 15 - x : x;
                UInt32 ty = (transform & 2) ? 15 - y : y;
                if (transform & 1)
                    std::swap(tx, ty);
                UInt32 below = 0;
                const UInt32 d = hilbertBitwise(tx, ty, 4, below);
                steps[transform * 256 + x * 16 + y] = static_cast<UInt16>((d << 2) | (transform ^ below));
            }
        }
    }
    return steps;
}();

/// The position of the cell `(x, y)` of a grid of 2^16 x 2^16 cells on the Hilbert curve, four levels at a time.
inline UInt32 hilbert(UInt32 x, UInt32 y)
{
    UInt32 d = 0;
    UInt32 transform = 0;
    for (int shift = 12; shift >= 0; shift -= 4)
    {
        const UInt32 step = hilbert_steps[transform * 256 + ((x >> shift) & 15) * 16 + ((y >> shift) & 15)];
        d = (d << 8) | (step >> 2);
        transform = step & 3;
    }
    return d;
}

}

class PackedBoxTree
{
public:
    /// The number of children of a node.
    static constexpr size_t node_size = 16;

    [[nodiscard]] bool empty() const { return ids.empty(); }
    [[nodiscard]] size_t size() const { return ids.size(); }

    /// The identifier of a box is its position in `boxes`. The coordinates must not be NaN.
    void build(std::span<const Box> boxes)
    {
        nodes.clear();
        ids.clear();
        level_offsets.clear();
        keys.clear();

        const size_t count = boxes.size();
        if (count == 0)
            return;

        Float64 min_x = std::numeric_limits<Float64>::infinity();
        Float64 min_y = min_x;
        Float64 max_x = -min_x;
        Float64 max_y = -min_x;
        /// The index of the pieces of noded lines has tens of millions of boxes, and every pass over them takes
        /// a part of a second: all of them look at the query.
        forEachWithInterrupt(boxes, [&](const Box & box)
        {
            min_x = std::min(min_x, box.min_corner.x);
            min_y = std::min(min_y, box.min_corner.y);
            max_x = std::max(max_x, box.max_corner.x);
            max_y = std::max(max_y, box.max_corner.y);
        });

        /// The centers are put on a grid of 2^16 x 2^16 cells. The halves are taken before the difference,
        /// so that nothing overflows for coordinates near the largest `Float64`.
        const Float64 width = max_x * 0.5 - min_x * 0.5;
        const Float64 height = max_y * 0.5 - min_y * 0.5;
        const Float64 scale_x = width > 0 ? 65535.0 / width : 0.0;
        const Float64 scale_y = height > 0 ? 65535.0 / height : 0.0;

        resizeWithInterrupt(keys, count);
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            const Box & box = boxes[i];
            const Float64 cx = (box.min_corner.x * 0.25 + box.max_corner.x * 0.25 - min_x * 0.5) * scale_x;
            const Float64 cy = (box.min_corner.y * 0.25 + box.max_corner.y * 0.25 - min_y * 0.5) * scale_y;
            keys[i] = (static_cast<UInt64>(PackedBoxTreeDetail::hilbert(cell(cx), cell(cy))) << 32) | static_cast<UInt64>(i);
        }
        sortKeys();

        resizeWithInterrupt(ids, count);
        nodes.reserve(packedTreeNodeCount(count, node_size));
        level_offsets.push_back(0);
        for (size_t i = 0; i < count; ++i)
        {
            /// The boxes are taken in the order of the curve, from all over the memory.
            checkInterrupt();
            ids[i] = static_cast<UInt32>(keys[i] & 0xFFFFFFFFULL);
            nodes.push_back(boxes[ids[i]]);
        }

        size_t level_begin = 0;
        size_t level_count = count;
        while (level_count > 1)
        {
            level_offsets.push_back(nodes.size());
            const size_t next_count = (level_count + node_size - 1) / node_size;
            for (size_t i = 0; i < next_count; ++i)
            {
                /// The children of a node.
                checkInterrupt(node_size);
                const size_t child_begin = level_begin + i * node_size;
                const size_t child_end = std::min(level_begin + level_count, child_begin + node_size);
                Box bound = nodes[child_begin];
                for (size_t child = child_begin + 1; child < child_end; ++child)
                {
                    bound.min_corner.x = std::min(bound.min_corner.x, nodes[child].min_corner.x);
                    bound.min_corner.y = std::min(bound.min_corner.y, nodes[child].min_corner.y);
                    bound.max_corner.x = std::max(bound.max_corner.x, nodes[child].max_corner.x);
                    bound.max_corner.y = std::max(bound.max_corner.y, nodes[child].max_corner.y);
                }
                nodes.push_back(bound);
            }
            level_begin = level_offsets.back();
            level_count = next_count;
        }
        level_offsets.push_back(nodes.size());
    }

    /// Calls `callback(id)` for every box that has a common point with `box` (the borders count).
    /// If the callback returns `bool`, a `true` stops the search; the function returns whether it was stopped.
    template <typename Callback>
    bool query(const Box & box, Callback && callback) const
    {
        if (ids.empty())
            return false;

        /// The nodes to visit, which intersect the box: a level (not the lowest one) and the position of the node in it.
        /// The tree has at most 8 levels (16^8 boxes), and a level adds at most `node_size` entries.
        struct Entry
        {
            UInt32 level;
            UInt32 index;
        };
        Entry stack[node_size * 9];
        size_t stack_size = 0;

        const size_t top_level = level_offsets.size() - 2;
        if (top_level == 0)
        {
            /// The only box.
            return intersects(nodes[0], box) && invoke(callback, ids[0]);
        }
        if (!intersects(nodes[level_offsets[top_level]], box))
            return false;
        stack[stack_size] = Entry{static_cast<UInt32>(top_level), 0};
        ++stack_size;

        while (stack_size != 0)
        {
            --stack_size;
            const Entry entry = stack[stack_size];
            const size_t child_level = entry.level - 1;
            const size_t child_count = level_offsets[child_level + 1] - level_offsets[child_level];
            const size_t begin = static_cast<size_t>(entry.index) * node_size;
            const size_t end = std::min(child_count, begin + node_size);
            const Box * children = nodes.data() + level_offsets[child_level];

            if (child_level == 0)
            {
                for (size_t i = begin; i < end; ++i)
                    if (intersects(children[i], box) && invoke(callback, ids[i]))
                        return true;
            }
            else
            {
                /// In the reverse order, so that the first child is visited first.
                for (size_t i = end; i > begin; --i)
                    if (intersects(children[i - 1], box))
                    {
                        stack[stack_size] = Entry{static_cast<UInt32>(child_level), static_cast<UInt32>(i - 1)};
                        ++stack_size;
                    }
            }
        }
        return false;
    }

    /// Calls `callback(id0, id1)` once for every pair of different boxes that have a common point (the borders count).
    /// The pairs come in an order that depends only on the boxes; which box of a pair is the first is not defined.
    /// If the callback returns `bool`, a `true` stops the search; the function returns whether it was stopped.
    /// It does less work than a query for every box: a pair of nodes that are apart is dropped with all their boxes.
    template <typename Callback>
    bool selfJoin(Callback && callback)
    {
        if (ids.size() < 2)
            return false;

        /// The pairs of nodes of one level (not the lowest one) that intersect; a node makes a pair with itself.
        join_stack.clear();
        join_stack.push_back(NodePair{static_cast<UInt32>(level_offsets.size() - 2), 0, 0});

        while (!join_stack.empty())
        {
            const NodePair pair = join_stack.back();
            join_stack.pop_back();
            checkInterrupt(node_size);

            const size_t child_level = pair.level - 1;
            const size_t child_count = level_offsets[child_level + 1] - level_offsets[child_level];
            const Box * children = nodes.data() + level_offsets[child_level];
            const size_t begin0 = static_cast<size_t>(pair.first) * node_size;
            const size_t end0 = std::min(child_count, begin0 + node_size);

            if (pair.first == pair.second)
            {
                for (size_t i = begin0; i < end0; ++i)
                {
                    if (child_level != 0)
                        join_stack.push_back(NodePair{static_cast<UInt32>(child_level), static_cast<UInt32>(i), static_cast<UInt32>(i)});
                    for (size_t j = i + 1; j < end0; ++j)
                    {
                        if (!intersects(children[i], children[j]))
                            continue;
                        if (child_level != 0)
                            join_stack.push_back(
                                NodePair{static_cast<UInt32>(child_level), static_cast<UInt32>(i), static_cast<UInt32>(j)});
                        else if (invokePair(callback, ids[i], ids[j]))
                            return true;
                    }
                }
            }
            else
            {
                const Box * parents = nodes.data() + level_offsets[pair.level];
                const Box & box0 = parents[pair.first];
                const Box & box1 = parents[pair.second];
                const size_t begin1 = static_cast<size_t>(pair.second) * node_size;
                const size_t end1 = std::min(child_count, begin1 + node_size);
                for (size_t i = begin0; i < end0; ++i)
                {
                    if (!intersects(children[i], box1))
                        continue;
                    for (size_t j = begin1; j < end1; ++j)
                    {
                        if (!intersects(children[j], box0) || !intersects(children[i], children[j]))
                            continue;
                        if (child_level != 0)
                            join_stack.push_back(
                                NodePair{static_cast<UInt32>(child_level), static_cast<UInt32>(i), static_cast<UInt32>(j)});
                        else if (invokePair(callback, ids[i], ids[j]))
                            return true;
                    }
                }
            }
        }
        return false;
    }

private:
    struct NodePair
    {
        UInt32 level;
        UInt32 first;
        UInt32 second;
    };

    Vector<Box> nodes;
    Vector<UInt32> ids;
    /// The nodes of level `i` are `nodes[level_offsets[i] .. level_offsets[i + 1])`; level 0 is the boxes themselves.
    Vector<size_t> level_offsets;
    Vector<UInt64> keys;
    Vector<UInt64> keys_buffer;
    Vector<NodePair> join_stack;

    static bool intersects(const Box & a, const Box & b)
    {
        return !(a.min_corner.x > b.max_corner.x || a.max_corner.x < b.min_corner.x
            || a.min_corner.y > b.max_corner.y || a.max_corner.y < b.min_corner.y);
    }

    template <typename Callback>
    static bool invoke(Callback & callback, UInt32 id)
    {
        if constexpr (std::is_same_v<decltype(callback(id)), bool>)
            return callback(id);
        else
        {
            callback(id);
            return false;
        }
    }

    template <typename Callback>
    static bool invokePair(Callback & callback, UInt32 id0, UInt32 id1)
    {
        if constexpr (std::is_same_v<decltype(callback(id0, id1)), bool>)
            return callback(id0, id1);
        else
        {
            callback(id0, id1);
            return false;
        }
    }

    /// Sorts `keys`. Their low halves are different numbers in the ascending order, so a stable sort
    /// by the high halves is enough: three passes of a radix sort of 11 bits.
    void sortKeys()
    {
        const size_t count = keys.size();
        if (count < 2048)
        {
            std::sort(keys.begin(), keys.end());
            return;
        }

        constexpr size_t radix_bits = 11;
        constexpr size_t radix_size = size_t(1) << radix_bits;
        constexpr UInt64 radix_mask = radix_size - 1;
        /// The keys can be tens of millions: the pass that counts them and the three passes that move them
        /// are parts of a second each, so they go in blocks, with a look at the query between them.
        std::array<UInt32, 3 * radix_size> starts{};
        forEachWithInterrupt(keys, [&](const UInt64 key)
        {
            const UInt64 high = key >> 32;
            ++starts[high & radix_mask];
            ++starts[radix_size + ((high >> radix_bits) & radix_mask)];
            ++starts[2 * radix_size + (high >> (2 * radix_bits))];
        });
        for (size_t pass = 0; pass < 3; ++pass)
        {
            UInt32 sum = 0;
            for (size_t i = 0; i < radix_size; ++i)
            {
                const UInt32 size_of_bucket = starts[pass * radix_size + i];
                starts[pass * radix_size + i] = sum;
                sum += size_of_bucket;
            }
        }

        resizeWithInterrupt(keys_buffer, count);
        UInt64 * from = keys.data();
        UInt64 * to = keys_buffer.data();
        for (size_t pass = 0; pass < 3; ++pass)
        {
            const size_t shift = 32 + pass * radix_bits;
            UInt32 * const pass_starts = starts.data() + pass * radix_size;
            const UInt64 * const source = from;
            UInt64 * const target = to;
            forEachIndexWithInterrupt(0, count, [&](size_t i)
            {
                auto & start = pass_starts[(source[i] >> shift) & radix_mask];
                target[start] = source[i];
                ++start;
            });
            std::swap(from, to);
        }
        /// After three passes the sorted keys are in the buffer.
        keys.swap(keys_buffer);
    }

    static UInt32 cell(Float64 value)
    {
        /// A NaN (which the caller must not pass) and values out of the range go to the first or the last cell.
        if (!(value > 0))
            return 0;
        return value >= 65535.0 ? 65535 : static_cast<UInt32>(value);
    }

};

}
