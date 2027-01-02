#pragma once

#include <Common/Geometry/PackedTreeSize.h>
#include <Common/Geometry/Types.h>
#include <Common/iota.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace DB::Geo
{

/** An index of boxes for the query "which boxes contain this point": a static R-tree, packed bottom-up
  * (sort-tile-recursive: the boxes are sorted by x into vertical slices and by y inside a slice).
  *
  * The tree is built once from all boxes, so it needs no node splits and is stored in three flat arrays;
  * every node but the last one of a level is full, which makes the tree as shallow as it can be.
  * It replaces a dynamically built R-tree with quadratic splits for a set of boxes that never changes.
  */
class BoxIndex
{
public:
    /// The number of children of a node.
    static constexpr size_t node_size = 16;

    BoxIndex() = default;

    /// The identifier of a box is its position in `boxes`.
    explicit BoxIndex(std::span<const Box> boxes)
    {
        const size_t count = boxes.size();
        if (count == 0)
            return;

        /// The order of the boxes in the leaves.
        ids.resize(count);
        iota(ids.data(), ids.size(), UInt32{0});

        /// A box with a NaN contains no point, so its place does not matter, but the comparison must be an ordering.
        auto key = [](Float64 doubled_center) { return std::isnan(doubled_center) ? 0.0 : doubled_center; };
        auto center_x = [&](UInt32 id) { return key(boxes[id].min_corner.x + boxes[id].max_corner.x); };
        auto center_y = [&](UInt32 id) { return key(boxes[id].min_corner.y + boxes[id].max_corner.y); };

        const size_t leaf_count = (count + node_size - 1) / node_size;
        const size_t slice_count = static_cast<size_t>(std::ceil(std::sqrt(static_cast<Float64>(leaf_count))));
        const size_t slice_size = slice_count * node_size;

        std::sort(ids.begin(), ids.end(), [&](UInt32 a, UInt32 b) { return center_x(a) < center_x(b); });
        for (size_t begin = 0; begin < count; begin += slice_size)
        {
            const size_t end = std::min(count, begin + slice_size);
            std::sort(ids.begin() + begin, ids.begin() + end, [&](UInt32 a, UInt32 b) { return center_y(a) < center_y(b); });
        }

        /// Level 0 is the boxes themselves in the order of `ids`; every next level has the bounding boxes
        /// of `node_size` consecutive nodes of the previous one.
        level_offsets.push_back(0);
        nodes.reserve(packedTreeNodeCount(count, node_size));
        for (UInt32 id : ids)
            nodes.push_back(boxes[id]);

        size_t level_begin = 0;
        size_t level_count = count;
        while (level_count > 1)
        {
            level_offsets.push_back(nodes.size());
            const size_t next_count = (level_count + node_size - 1) / node_size;
            for (size_t i = 0; i < next_count; ++i)
            {
                const size_t child_begin = level_begin + i * node_size;
                const size_t child_end = std::min(level_begin + level_count, child_begin + node_size);
                /// Starts from the box that contains nothing, so that a NaN of a child never gets into the bound
                /// (`std::min` and `std::max` return the first argument if the second one is a NaN).
                constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
                Box bound{Point{infinity, infinity}, Point{-infinity, -infinity}};
                for (size_t child = child_begin; child < child_end; ++child)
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

    [[nodiscard]] bool empty() const { return ids.empty(); }
    [[nodiscard]] size_t size() const { return ids.size(); }

    /// Calls `callback(id)` for every box that has the point strictly inside (not on its border),
    /// until a call returns true. Returns whether a call returned true.
    template <typename Callback>
    [[nodiscard]] bool anyOfBoxesContaining(Float64 x, Float64 y, Callback && callback) const
    {
        if (ids.empty())
            return false;

        const size_t top_level = level_offsets.size() - 2;
        return visit(top_level, 0, x, y, callback);
    }

    /// Calls `callback(id)` for every box that has a common point with `query` (borders included),
    /// until a call returns true. Returns whether a call returned true.
    template <typename Callback>
    [[nodiscard]] bool anyOfBoxesIntersecting(const Box & query, Callback && callback) const
    {
        if (ids.empty())
            return false;

        const size_t top_level = level_offsets.size() - 2;
        return visitIntersecting(top_level, 0, query, callback);
    }

    [[nodiscard]] size_t allocatedBytes() const
    {
        return nodes.capacity() * sizeof(Box) + ids.capacity() * sizeof(UInt32) + level_offsets.capacity() * sizeof(size_t);
    }

private:
    Vector<Box> nodes;
    Vector<UInt32> ids;
    /// The nodes of level `i` are `nodes[level_offsets[i] .. level_offsets[i + 1])`.
    Vector<size_t> level_offsets;

    static bool strictlyInside(const Box & box, Float64 x, Float64 y)
    {
        return x > box.min_corner.x && x < box.max_corner.x && y > box.min_corner.y && y < box.max_corner.y;
    }

    static bool intersect(const Box & box, const Box & query)
    {
        return box.min_corner.x <= query.max_corner.x && box.max_corner.x >= query.min_corner.x
            && box.min_corner.y <= query.max_corner.y && box.max_corner.y >= query.min_corner.y;
    }

    /// The range of the children of the node `index` of `level` (or the node itself on the top level).
    [[nodiscard]] std::pair<size_t, size_t> children(size_t level, size_t index) const
    {
        const size_t level_count = level_offsets[level + 1] - level_offsets[level];
        if (level + 2 == level_offsets.size())
            return {0, level_count};
        return {index * node_size, std::min(level_count, index * node_size + node_size)};
    }

    /// Visits the children of the node `index` of `level` (or the node itself on the top level).
    template <typename Callback>
    [[nodiscard]] bool visit(size_t level, size_t index, Float64 x, Float64 y, Callback & callback) const
    {
        const size_t level_begin = level_offsets[level];
        const size_t level_count = level_offsets[level + 1] - level_begin;

        size_t begin = 0;
        size_t end = 0;
        if (level + 2 == level_offsets.size())
        {
            /// The top level: all its nodes (there is one, unless the whole index is one box per node).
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
            /// A point strictly inside a box is strictly inside the bounding boxes of the nodes above it too.
            if (!strictlyInside(nodes[level_begin + i], x, y))
                continue;

            if (level == 0)
            {
                if (callback(static_cast<size_t>(ids[i])))
                    return true;
            }
            else if (visit(level - 1, i, x, y, callback))
                return true;
        }
        return false;
    }

    /// Visits the children of the node `index` of `level` that intersect `query`. Separate from `visit`: one generic
    /// traversal with a filter made `pointInPolygon` slower.
    template <typename Callback>
    [[nodiscard]] bool visitIntersecting(size_t level, size_t index, const Box & query, Callback & callback) const
    {
        const size_t level_begin = level_offsets[level];
        const auto [begin, end] = children(level, index);
        for (size_t i = begin; i < end; ++i)
        {
            if (!intersect(nodes[level_begin + i], query))
                continue;

            if (level == 0)
            {
                if (callback(static_cast<size_t>(ids[i])))
                    return true;
            }
            else if (visitIntersecting(level - 1, i, query, callback))
                return true;
        }
        return false;
    }
};

}
