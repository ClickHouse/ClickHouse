#include <Common/Geometry/PointInGeometry.h>

#include <Common/Geometry/Math.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/TraverseStrategies.h>

#include <algorithm>
#include <cmath>

namespace DB::Geo
{

int PointInRing<Cartesian>::apply(const Point & point, PointsView ring)
{
    if (ring.size() < 4)
        return -1;
    return applyToLine(point, ring);
}

int PointInRing<Cartesian>::applyToLine(const Point & point, PointsView ring)
{
    const size_t size = ring.size();
    if (size < 2)
        return -1;

    const Float64 px = point.x;
    const Float64 py = point.y;
    const Probe band = probe(point);
    const Point * const data = ring.data();

    /// The winding number is counted in halves: a segment that passes the vertical line of the point adds 2 or -2,
    /// a segment that starts or ends on the line adds 1 or -1, if the point is below the segment
    /// (segments above the point are not counted).
    int count = 0;

    size_t index = 0;
    int zone = band.zone(data[0].x);
    while (true)
    {
        /// Most segments have both ends on one side of the line and count for nothing:
        /// go to the last point of the run of points that are on the side of the point `index`.
        if (zone < 0)
        {
            size_t next = index + 1;
            while (next + 4 <= size
                && ((data[next].x < band.lower) & (data[next + 1].x < band.lower) & (data[next + 2].x < band.lower) & (data[next + 3].x < band.lower)))
                next += 4;
            while (next < size && data[next].x < band.lower)
                ++next;
            index = next - 1;
        }
        else if (zone > 0)
        {
            size_t next = index + 1;
            while (next + 4 <= size
                && ((data[next].x > band.upper) & (data[next + 1].x > band.upper) & (data[next + 2].x > band.upper) & (data[next + 3].x > band.upper)))
                next += 4;
            while (next < size && data[next].x > band.upper)
                ++next;
            index = next - 1;
        }

        if (index + 1 == size)
            break;

        const Point & previous = data[index];
        const Point & current = data[index + 1];
        const int previous_zone = zone;
        zone = band.zone(current.x);
        ++index;

        int segment_count = 0;
        int side = 0;
        if (previous_zone != 0 && zone != 0)
        {
            /// The segment crosses the line and neither end is near to it.
            /// (If a coordinate is not a number, the filter does not know the side, whatever the magnitude is.)
            segment_count = previous_zone < 0 ? 2 : -2;
            const Float64 magnitude = std::max(
                {std::fabs(previous.x), std::fabs(previous.y), std::fabs(current.x), std::fabs(current.y), std::fabs(px), std::fabs(py), 1.0});
            side = SideFilter<Cartesian>::certainSide(previous, current, point, magnitude);
            if (side == 0)
                side = Side<Cartesian>::apply(previous, current, point);
        }
        else
        {
            const bool equal1 = Math::equals(previous.x, px);
            const bool equal2 = Math::equals(current.x, px);

            if (equal1 && equal2)
            {
                /// The segment is vertical within the tolerance: the point is on it or the segment does not count.
                if ((previous.y <= py && current.y >= py) || (current.y <= py && previous.y >= py))
                    return 0;
                continue;
            }

            if (equal1)
                segment_count = current.x > px ? 1 : -1;
            else if (equal2)
                segment_count = previous.x > px ? -1 : 1;
            else if (previous.x < px && current.x > px)
                segment_count = 2;
            else if (current.x < px && previous.x > px)
                segment_count = -2;
            else
                continue;

            if (equal1 || equal2)
            {
                /// One end is on the line: the other end tells nothing about the side, only the height of this end does.
                const Float64 end_y = equal1 ? previous.y : current.y;
                if (Math::equals(py, end_y))
                    side = 0;
                else
                    side = py < end_y ? -segment_count : segment_count;
            }
            else
                side = Side<Cartesian>::apply(previous, current, point);
        }

        if (side == 0)
            return 0;

        if (side * segment_count > 0)
            count += segment_count;
    }

    return count == 0 ? -1 : 1;
}

PointInRing<Cartesian>::Bounds PointInRing<Cartesian>::bounds(PointsView ring)
{
    /// Points whose `x` is not a number are skipped: no comparison with them is true, so they count for nothing in `apply` too.
    Bounds res;
    for (const Point & point : ring)
    {
        res.min_x = std::min(res.min_x, point.x);
        res.max_x = std::max(res.max_x, point.x);
    }
    return res;
}

}
