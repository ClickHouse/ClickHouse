#pragma once

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>
#include <Common/Geometry/PackedTreeSize.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB::Geo
{

/** An index of boxes for the query "which boxes intersect this box": a static R-tree, packed bottom-up
  * (sort-tile-recursive, as `BoxIndex`), in flat arrays.
  *
  * The set of boxes never changes, but the content of a box can: every box has a counter of what is alive inside it
  * (`decrease`), and the queries skip the boxes, and the whole nodes, where nothing is alive; a box can grow (`expand`).
  * This is enough for the simplification algorithms, which only remove elements and replace a run of elements
  * by one element that starts where the run started.
  *
  * It is used by `simplifyPreserveTopology` (runs of consecutive segments of a line; the envelopes of the lines)
  * and by `simplifyPolygonHull` (the envelopes of the rings).
  *
  * It is not `PackedBoxTree` of `NodingIndex.h`, which is a static index without the counters. Two classes of one name
  * in `DB::Geo` would be a violation of the one definition rule even if no file includes both: the linker keeps one
  * copy of every inline function of a name, the destructor included.
  */
class CountingBoxTree
{
public:
    /// The number of children of a node.
    static constexpr size_t node_size = 16;

    CountingBoxTree() = default;

    /// The identifier of a box is its position in `boxes`. `weights` are the numbers of alive elements of the boxes;
    /// without them every box has one. The sum of the weights must be less than 2^32.
    void build(std::span<const Box> boxes, std::span<const UInt32> weights = {})
    {
        nodes.clear();
        alive.clear();
        ids.clear();
        positions.clear();
        level_offsets.clear();

        const size_t count = boxes.size();
        if (count == 0)
            return;

        /// The index of the rings of a multi-polygon has millions of boxes: every pass over them looks at the query.
        resizeWithInterrupt(ids, count);
        forEachIndexWithInterrupt(0, count, [&](size_t i) { ids[i] = static_cast<UInt32>(i); });

        /// The coordinates are finite in every use, but the comparison must be an ordering for any values.
        auto key = [](Float64 doubled_center) { return std::isnan(doubled_center) ? 0.0 : doubled_center; };
        auto center_x = [&](UInt32 id) { return key(boxes[id].min_corner.x + boxes[id].max_corner.x); };
        auto center_y = [&](UInt32 id) { return key(boxes[id].min_corner.y + boxes[id].max_corner.y); };

        if (count > node_size)
        {
            const size_t leaf_count = (count + node_size - 1) / node_size;
            const size_t slice_count = static_cast<size_t>(std::ceil(std::sqrt(static_cast<Float64>(leaf_count))));
            const size_t slice_size = slice_count * node_size;

            /// The identifier breaks the ties, so that the layout does not depend on the algorithm of the sort:
            /// no two elements are equivalent.
            interruptibleSort(ids.begin(), ids.end(), [&](UInt32 a, UInt32 b)
            {
                const Float64 key_a = center_x(a);
                const Float64 key_b = center_x(b);
                return key_a < key_b || (key_a == key_b && a < b);
            });
            for (size_t begin = 0; begin < count; begin += slice_size)
            {
                const size_t end = std::min(count, begin + slice_size);
                interruptibleSort(ids.begin() + begin, ids.begin() + end, [&](UInt32 a, UInt32 b)
                {
                    const Float64 key_a = center_y(a);
                    const Float64 key_b = center_y(b);
                    return key_a < key_b || (key_a == key_b && a < b);
                });
            }
        }

        resizeWithInterrupt(positions, count);
        for (size_t position = 0; position < count; ++position)
        {
            checkInterruptAtStep(position);
            positions[ids[position]] = static_cast<UInt32>(position);
        }

        /// Level 0 is the boxes themselves in the order of `ids`; every next level has the bounding boxes
        /// of `node_size` consecutive nodes of the previous one.
        level_offsets.push_back(0);
        nodes.reserve(packedTreeNodeCount(count, node_size));
        alive.reserve(packedTreeNodeCount(count, node_size));
        for (size_t position = 0; position < count; ++position)
        {
            checkInterruptAtStep(position);
            const UInt32 id = ids[position];
            nodes.push_back(boxes[id]);
            alive.push_back(weights.empty() ? 1 : weights[id]);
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
                constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
                Box bound{Point{infinity, infinity}, Point{-infinity, -infinity}};
                UInt32 total = 0;
                for (size_t child = child_begin; child < child_end; ++child)
                {
                    bound.min_corner.x = std::min(bound.min_corner.x, nodes[child].min_corner.x);
                    bound.min_corner.y = std::min(bound.min_corner.y, nodes[child].min_corner.y);
                    bound.max_corner.x = std::max(bound.max_corner.x, nodes[child].max_corner.x);
                    bound.max_corner.y = std::max(bound.max_corner.y, nodes[child].max_corner.y);
                    total += alive[child];
                }
                nodes.push_back(bound);
                alive.push_back(total);
            }
            level_begin = level_offsets.back();
            level_count = next_count;
        }
        level_offsets.push_back(nodes.size());
    }

    [[nodiscard]] bool empty() const { return ids.empty(); }
    [[nodiscard]] size_t size() const { return ids.size(); }

    /// Calls `callback(id)` for every box that intersects `query` (the borders count) and has something alive,
    /// until a call returns true. Returns whether a call returned true.
    template <typename Callback>
    [[nodiscard]] bool anyIntersecting(const Box & query, Callback && callback) const
    {
        if (ids.empty())
            return false;
        const size_t top_level = level_offsets.size() - 2;
        return visit(top_level, 0, query, callback);
    }

    /// `count` elements of the box `id` are not alive any more.
    void decrease(size_t id, UInt32 count)
    {
        size_t index = positions[id];
        for (size_t level = 0; level + 1 < level_offsets.size(); ++level)
        {
            alive[level_offsets[level] + index] -= count;
            index /= node_size;
        }
    }

    /// The box `id` grows to contain the point.
    void expand(size_t id, const Point & point)
    {
        size_t index = positions[id];
        for (size_t level = 0; level + 1 < level_offsets.size(); ++level)
        {
            Box & box = nodes[level_offsets[level] + index];
            box.min_corner.x = std::min(box.min_corner.x, point.x);
            box.min_corner.y = std::min(box.min_corner.y, point.y);
            box.max_corner.x = std::max(box.max_corner.x, point.x);
            box.max_corner.y = std::max(box.max_corner.y, point.y);
            index /= node_size;
        }
    }

private:
    Vector<Box> nodes;
    /// The number of alive elements under every node; parallel to `nodes`.
    Vector<UInt32> alive;
    /// The identifier of the box at a position of level 0, and the position of a box.
    Vector<UInt32> ids;
    Vector<UInt32> positions;
    /// The nodes of level `i` are `nodes[level_offsets[i] .. level_offsets[i + 1])`.
    Vector<size_t> level_offsets;

    static bool intersects(const Box & a, const Box & b)
    {
        return a.min_corner.x <= b.max_corner.x && a.max_corner.x >= b.min_corner.x && a.min_corner.y <= b.max_corner.y
            && a.max_corner.y >= b.min_corner.y;
    }

    /// Visits the children of the node `index` of `level` (or all nodes of the top level).
    /// The depth of the recursion is the height of the tree: at most 8 for 2^32 boxes.
    template <typename Callback>
    [[nodiscard]] bool visit(size_t level, size_t index, const Box & query, Callback & callback) const
    {
        const size_t level_begin = level_offsets[level];
        const size_t level_count = level_offsets[level + 1] - level_begin;

        size_t begin = 0;
        size_t end = 0;
        if (level + 2 == level_offsets.size())
        {
            begin = 0;
            end = level_count;
        }
        else
        {
            begin = index * node_size;
            end = std::min(level_count, begin + node_size);
        }

        for (size_t i = begin; i < end; ++i)
        {
            if (alive[level_begin + i] == 0 || !intersects(nodes[level_begin + i], query))
                continue;

            if (level == 0)
            {
                if (callback(static_cast<size_t>(ids[i])))
                    return true;
            }
            else if (visit(level - 1, i, query, callback))
                return true;
        }
        return false;
    }
};

}
