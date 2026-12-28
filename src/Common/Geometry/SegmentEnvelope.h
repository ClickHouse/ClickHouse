#pragma once

#include <Common/Geometry/Types.h>

#include <algorithm>
#include <limits>

/// Bounding boxes of chains of segments, and the relations of the boxes.
/// The boundaries of geometries are cut into sections with such boxes to find the segments that can intersect.

namespace DB::Geo
{

/** `SegmentEnvelope<CS>`:
  * - `assignChain(box, points, point_count, directions)`: `box` becomes the bounding box of the chain of segments
  *   through the points (at least two). All segments of the chain go in the same `directions` in the two dimensions
  *   (as `SectionStrategy<CS>::directions` tells; other values mean that all the segments have zero length).
  *   The result is the same as of taking the envelope of the first segment and expanding it with every next segment;
  * - `expandBox(box, other)`: `box` is extended to cover the box `other`;
  * - `disjoint(box1, box2)`: the boxes have no common points.
  */
template <typename CS>
struct SegmentEnvelope;

template <>
struct SegmentEnvelope<Cartesian>
{
    static void assignChain(Box & box, const Point * points, size_t point_count, const Int8 directions[2])
    {
        /// A straight segment is inside the box of its ends, so the box of the chain is the box of its points.
        /// And where the coordinate grows (or decreases) along the whole chain, its extent is between the ends of the chain.
        const Point & first = points[0];
        const Point & last = points[point_count - 1];

        if (directions[0] == 1)
        {
            box.min_corner.x = first.x;
            box.max_corner.x = last.x;
        }
        else if (directions[0] == -1)
        {
            box.min_corner.x = last.x;
            box.max_corner.x = first.x;
        }
        else
        {
            /// The coordinate is constant, or the segments have zero length and the coordinates differ within the tolerance,
            /// or there are not-a-numbers: the points are added one by one, with the comparisons that Boost.Geometry does.
            Float64 min = first.x;
            Float64 max = first.x;
            for (size_t i = 1; i < point_count; ++i)
            {
                /// The kept value is the first argument: see `expandPoint`.
                const Float64 value = points[i].x;
                min = std::min(min, value);
                max = std::max(max, value);
            }
            box.min_corner.x = min;
            box.max_corner.x = max;
        }

        if (directions[1] == 1)
        {
            box.min_corner.y = first.y;
            box.max_corner.y = last.y;
        }
        else if (directions[1] == -1)
        {
            box.min_corner.y = last.y;
            box.max_corner.y = first.y;
        }
        else
        {
            Float64 min = first.y;
            Float64 max = first.y;
            for (size_t i = 1; i < point_count; ++i)
            {
                /// The kept value is the first argument: see `expandPoint`.
                const Float64 value = points[i].y;
                min = std::min(min, value);
                max = std::max(max, value);
            }
            box.min_corner.y = min;
            box.max_corner.y = max;
        }
    }

    static void expandBox(Box & box, const Box & other)
    {
        expandPoint(box, other.min_corner);
        expandPoint(box, other.max_corner);
    }

    static bool disjoint(const Box & box1, const Box & box2)
    {
        /// Without short-circuit evaluation: the outcomes are hard to predict, and the comparisons are cheap.
        return static_cast<bool>(
            static_cast<int>(box1.max_corner.x < box2.min_corner.x) | static_cast<int>(box1.min_corner.x > box2.max_corner.x)
            | static_cast<int>(box1.max_corner.y < box2.min_corner.y) | static_cast<int>(box1.min_corner.y > box2.max_corner.y));
    }

private:
    /// The coordinate of the box is the first argument: it is kept when the two are equal (also for zeros
    /// of different signs) or not comparable, as `if (point.x < box.min_corner.x) box.min_corner.x = point.x` does.
    static void expandPoint(Box & box, const Point & point)
    {
        box.min_corner.x = std::min(box.min_corner.x, point.x);
        box.max_corner.x = std::max(box.max_corner.x, point.x);
        box.min_corner.y = std::min(box.min_corner.y, point.y);
        box.max_corner.y = std::max(box.max_corner.y, point.y);
    }
};

namespace Detail
{

/// The box that covers nothing: extending it with anything gives that thing.
inline Box inverseBox()
{
    Box box;
    box.min_corner = Point(std::numeric_limits<Float64>::max(), std::numeric_limits<Float64>::max());
    box.max_corner = Point(std::numeric_limits<Float64>::lowest(), std::numeric_limits<Float64>::lowest());
    return box;
}

}

}
