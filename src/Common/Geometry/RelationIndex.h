#pragma once

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/PackedTreeSize.h>
#include <Common/Geometry/Types.h>

#include <algorithm>
#include <limits>

/** An index of the segments of a geometry for the topological relation (`Relation.h`): a static tree of bounding boxes.
  *
  * The leaves are the segments in the order in which they follow in the lines and rings of the geometry, and a node
  * is the bounding box of `fanout` consecutive nodes of the level below. Consecutive segments of a line are near to
  * each other, so the boxes are tight without any sorting, the tree is built in one pass, and a search visits
  * the segments in their order in the geometry (the point location relies on it).
  *
  * Two queries: the segments whose boxes intersect a box (a point, a ray), and the pairs of segments of two trees
  * whose boxes intersect (the candidates for an intersection), found by descending both trees at once.
  */

namespace DB::Geo::Relation::Detail
{

inline bool boxesIntersect(const Box & a, const Box & b)
{
    return a.min_corner.x <= b.max_corner.x && b.min_corner.x <= a.max_corner.x
        && a.min_corner.y <= b.max_corner.y && b.min_corner.y <= a.max_corner.y;
}

inline Box segmentBox(const Point & a, const Point & b)
{
    return Box(Point(std::min(a.x, b.x), std::min(a.y, b.y)), Point(std::max(a.x, b.x), std::max(a.y, b.y)));
}

class SegmentTree
{
public:
    static constexpr size_t fanout = 8;

    /// A segment is identified by the index of its first point in the array of points of the geometry.
    Vector<UInt32> segments;

    void clear()
    {
        segments.clear();
        boxes.clear();
        level_begin.clear();
    }

    [[nodiscard]] bool empty() const { return segments.empty(); }

    /// Builds the tree of `segments`, which the caller has filled; `points` is the array the segments refer to.
    void build(const Point * points)
    {
        boxes.clear();
        level_begin.clear();
        const size_t count = segments.size();
        if (count == 0)
            return;

        boxes.reserve(packedTreeNodeCount(count, fanout));
        level_begin.push_back(0);
        for (size_t i = 0; i < count; ++i)
        {
            checkInterruptAtStep(i);
            const UInt32 segment = segments[i];
            boxes.push_back(segmentBox(points[segment], points[segment + 1]));
        }

        size_t begin = 0;
        size_t level_count = count;
        while (level_count > 1)
        {
            level_begin.push_back(static_cast<UInt32>(boxes.size()));
            const size_t next_count = (level_count + fanout - 1) / fanout;
            for (size_t i = 0; i < next_count; ++i)
            {
                checkInterruptAtStep(i);
                const size_t child_begin = begin + i * fanout;
                const size_t child_end = std::min(begin + level_count, child_begin + fanout);
                Box bound = boxes[child_begin];
                for (size_t child = child_begin + 1; child < child_end; ++child)
                {
                    const Box & box = boxes[child];
                    bound.min_corner.x = std::min(bound.min_corner.x, box.min_corner.x);
                    bound.min_corner.y = std::min(bound.min_corner.y, box.min_corner.y);
                    bound.max_corner.x = std::max(bound.max_corner.x, box.max_corner.x);
                    bound.max_corner.y = std::max(bound.max_corner.y, box.max_corner.y);
                }
                boxes.push_back(bound);
            }
            begin = level_begin.back();
            level_count = next_count;
        }
        level_begin.push_back(static_cast<UInt32>(boxes.size()));
    }

    /// Calls `callback(segment)` for every segment whose box intersects `box`, in the order of the segments,
    /// until a call returns true. Returns whether a call returned true.
    template <typename Callback>
    bool query(const Box & box, Callback && callback) const
    {
        if (segments.empty())
            return false;
        const size_t top = level_begin.size() - 2;
        if (!boxesIntersect(boxes[level_begin[top]], box))
            return false;
        return visit(top, 0, box, callback);
    }

    [[nodiscard]] size_t levelCount() const { return level_begin.empty() ? 0 : level_begin.size() - 1; }
    [[nodiscard]] size_t levelSize(size_t level) const { return level_begin[level + 1] - level_begin[level]; }
    [[nodiscard]] const Box & box(size_t level, size_t index) const { return boxes[level_begin[level] + index]; }

    [[nodiscard]] size_t allocatedBytes() const
    {
        return segments.capacity() * sizeof(UInt32) + boxes.capacity() * sizeof(Box) + level_begin.capacity() * sizeof(UInt32);
    }

private:
    /// The boxes of all levels: the segments first (level 0), the root last.
    Vector<Box> boxes;
    /// The boxes of level `i` are `boxes[level_begin[i] .. level_begin[i + 1])`.
    Vector<UInt32> level_begin;

    /// The node `index` of `level` intersects the box. The depth of the recursion is the number of levels:
    /// at most 11 for 2^32 segments.
    template <typename Callback>
    bool visit(size_t level, size_t index, const Box & box, Callback & callback) const
    {
        if (level == 0)
            return callback(segments[index]);

        checkInterrupt();
        const size_t child_begin = index * fanout;
        const size_t child_end = std::min(levelSize(level - 1), child_begin + fanout);
        const Box * children = boxes.data() + level_begin[level - 1];
        for (size_t child = child_begin; child < child_end; ++child)
            if (boxesIntersect(children[child], box) && visit(level - 1, child, box, callback))
                return true;
        return false;
    }
};

namespace TreeJoin
{

/// The nodes `index_a` of `level_a` and `index_b` of `level_b` intersect.
template <typename Callback>
bool visit(
    const SegmentTree & a, size_t level_a, size_t index_a, const SegmentTree & b, size_t level_b, size_t index_b, Callback & callback)
{
    /// The boxes of the teeth of a comb or of a star intersect the boxes of thousands of other teeth:
    /// the number of the pairs is far from linear then.
    checkInterrupt();
    if (level_a == 0 && level_b == 0)
        return callback(a.segments[index_a], b.segments[index_b]);

    /// The node of the higher level is opened, so that the boxes that are compared are of similar sizes.
    if (level_a >= level_b)
    {
        const Box & other = b.box(level_b, index_b);
        const size_t child_begin = index_a * SegmentTree::fanout;
        const size_t child_end = std::min(a.levelSize(level_a - 1), child_begin + SegmentTree::fanout);
        for (size_t child = child_begin; child < child_end; ++child)
            if (boxesIntersect(a.box(level_a - 1, child), other) && visit(a, level_a - 1, child, b, level_b, index_b, callback))
                return true;
    }
    else
    {
        const Box & other = a.box(level_a, index_a);
        const size_t child_begin = index_b * SegmentTree::fanout;
        const size_t child_end = std::min(b.levelSize(level_b - 1), child_begin + SegmentTree::fanout);
        for (size_t child = child_begin; child < child_end; ++child)
            if (boxesIntersect(b.box(level_b - 1, child), other) && visit(a, level_a, index_a, b, level_b - 1, child, callback))
                return true;
    }
    return false;
}

}

/// Calls `callback(segment_a, segment_b)` for every pair of segments of the two trees whose boxes intersect,
/// until a call returns true. Returns whether a call returned true.
template <typename Callback>
bool joinTrees(const SegmentTree & a, const SegmentTree & b, Callback && callback)
{
    if (a.empty() || b.empty())
        return false;
    const size_t top_a = a.levelCount() - 1;
    const size_t top_b = b.levelCount() - 1;
    if (!boxesIntersect(a.box(top_a, 0), b.box(top_b, 0)))
        return false;
    return TreeJoin::visit(a, top_a, 0, b, top_b, 0, callback);
}

}
