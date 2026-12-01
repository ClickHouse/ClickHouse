#include <Common/Geometry/SphericalSegmentEnvelope.h>

#include <Common/Geometry/SphericalTrig.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numbers>

namespace DB::Geo
{

namespace
{

using Detail::normalizeLongitude;

constexpr Float64 radians_to_degrees = 180.0 / std::numbers::pi;
constexpr Float64 half_pi = std::numbers::pi / 2;

/// The box that covers nothing (see `Detail::inverseBox`) is not a box of longitudes and latitudes: it is passed over.
bool isInverse(const Box & box)
{
    constexpr Float64 high = std::numeric_limits<Float64>::max();
    constexpr Float64 low = std::numeric_limits<Float64>::lowest();
    return box.min_corner.x == high && box.min_corner.y == high && box.max_corner.x == low && box.max_corner.y == low;
}

/// A box in the canonical form: the start of its longitudes in (-180, 180], and the end not less than the start.
Box normalizedBox(const Box & box)
{
    if (isInverse(box))
        return box;

    Float64 lon_min = box.min_corner.x;
    Float64 lon_max = box.max_corner.x;
    const Float64 lat_min = box.min_corner.y;
    const Float64 lat_max = box.max_corner.y;

    /// A band between two parallels.
    const bool band = Math::largerOrEquals(std::fabs(lon_min - lon_max), 360.0);

    normalizeLongitude(lon_min);
    normalizeLongitude(lon_max);

    if ((Math::equals(lat_min, -90.0) && Math::equals(lat_max, -90.0)) || (Math::equals(lat_min, 90.0) && Math::equals(lat_max, 90.0)))
    {
        /// The box is a pole.
        lon_min = 0;
        lon_max = 0;
    }
    else if (band)
    {
        lon_min = -180.0;
        lon_max = 180.0;
    }
    else if (lon_min > lon_max)
    {
        /// The box crosses the antimeridian.
        lon_max += 360.0;
    }

    return Box(Point(lon_min, lat_min), Point(lon_max, lat_max));
}

struct Interval
{
    Float64 left;
    Float64 right;
};

/// The largest gap between intervals of longitudes that are sorted along a line (not around the circle).
/// It is found by a sweep over the ends of the intervals in a priority queue, with the standard heap functions:
/// ends that are equal within the tolerance are taken in the order the heap gives them.
struct GapEvent
{
    const Interval * interval;
    bool is_start;

    Float64 time() const { return is_start ? interval->left : interval->right; }

    bool operator<(const GapEvent & other) const
    {
        if (!Math::equals(time(), other.time()))
            return time() < other.time();
        /// A start is before an end with the same time.
        return is_start && !other.is_start;
    }
};

Float64 maximumGap(const Interval * intervals, size_t count, Float64 & gap_left, Float64 & gap_right)
{
    auto greater = [](const GapEvent & event1, const GapEvent & event2) { return event2 < event1; };

    /// A start of an interval is replaced by its end when it is taken out, so the queue does not grow.
    GapEvent queue[4];
    size_t size = count;
    for (size_t i = 0; i < count; ++i)
        queue[i] = GapEvent{&intervals[i], true};
    std::make_heap(queue, queue + size, greater);

    size_t overlap_count = 0;
    gap_left = 0;
    gap_right = 0;

    while (size > 0)
    {
        const GapEvent event = queue[0];
        std::pop_heap(queue, queue + size, greater);
        --size;

        if (event.is_start)
        {
            ++overlap_count;
            queue[size] = GapEvent{event.interval, false};
            ++size;
            std::push_heap(queue, queue + size, greater);
        }
        else
        {
            --overlap_count;
            if (overlap_count == 0 && size > 0)
            {
                /// No interval covers the place between this end and the next start.
                const Float64 next_time = queue[0].interval->left;
                const Float64 gap = next_time - event.time();
                if (gap > gap_right - gap_left)
                {
                    gap_left = event.time();
                    gap_right = next_time;
                }
            }
        }
    }

    return gap_right - gap_left;
}

/// The box that covers two boxes in the canonical form. Of the two ways to cover their longitudes
/// (around one side of the globe or around the other) the shorter one is taken.
Box envelopeOfBoxes(const Box & box0, const Box & box1)
{
    const Box * boxes[2] = {&box0, &box1};

    /// The first of the boxes with the smallest (largest) latitude.
    const size_t index_of_min = Math::smaller(box1.min_corner.y, box0.min_corner.y) ? 1 : 0;
    const size_t index_of_max = Math::smaller(box0.max_corner.y, box1.max_corner.y) ? 1 : 0;

    /// The intervals of longitudes, cut at the antimeridian.
    Interval intervals[4];
    size_t count = 0;
    for (const Box * box : boxes)
    {
        if (isInverse(*box))
            continue;

        /// A box that is a pole has no longitudes.
        if (Math::equals(box->min_corner.y, 90.0) || Math::equals(box->max_corner.y, -90.0))
            continue;

        const Float64 lon_left = box->min_corner.x;
        const Float64 lon_right = box->max_corner.x;
        if (Math::larger(lon_right, 180.0))
        {
            intervals[count++] = Interval{lon_left, 180.0};
            intervals[count++] = Interval{-180.0, lon_right - 360.0};
        }
        else
            intervals[count++] = Interval{lon_left, lon_right};
    }

    Float64 lon_min = 0;
    Float64 lon_max = 0;
    if (count > 0)
    {
        size_t first = 0;
        size_t last = 0;
        for (size_t i = 1; i < count; ++i)
        {
            if (Math::smaller(intervals[i].left, intervals[first].left))
                first = i;
            if (Math::smaller(intervals[last].right, intervals[i].right))
                last = i;
        }
        lon_min = intervals[first].left;
        lon_max = intervals[last].right;

        if (Math::larger(lon_max - lon_min, 180.0))
        {
            /// The intervals span more than a half of the globe. If there is a gap between them
            /// that is larger than the gap across the antimeridian, the box goes across the antimeridian instead.
            Float64 gap_left;
            Float64 gap_right;
            const Float64 gap = maximumGap(intervals, count, gap_left, gap_right);
            if (Math::larger(gap, 0.0))
            {
                const Float64 wrapped_gap = 360.0 + lon_min - lon_max;
                if (Math::larger(gap, wrapped_gap))
                {
                    lon_min = gap_right;
                    lon_max = gap_left + 360.0;
                }
            }
        }
    }

    return Box(Point(lon_min, boxes[index_of_min]->min_corner.y), Point(lon_max, boxes[index_of_max]->max_corner.y));
}

}

void SegmentEnvelope<Spherical>::assignSegment(Box & box, const Point & p1, const Point & p2)
{
    /// The ends with the longitudes in (-180, 180]; a pole has the longitude zero.
    Float64 lon1 = p1.x;
    Float64 lat1 = p1.y;
    Float64 lon2 = p2.x;
    Float64 lat2 = p2.y;

    normalizeLongitude(lon1);
    const bool is_pole1 = Math::equals(std::fabs(lat1), 90.0);
    if (is_pole1)
        lon1 = 0;

    normalizeLongitude(lon2);
    const bool is_pole2 = Math::equals(std::fabs(lat2), 90.0);
    if (is_pole2)
        lon2 = 0;

    /// The functions of the latitudes follow the ends through the swaps below.
    SphericalTrig trig1 = sphericalTrig(p1);
    SphericalTrig trig2 = sphericalTrig(p2);

    /// An arc to a pole goes along the meridian of its other end.
    if (is_pole1 && is_pole2)
    {
        lon1 = 0;
        lon2 = 0;
    }
    else if (is_pole1)
        lon1 = lon2;
    else if (is_pole2)
        lon2 = lon1;

    if (lon1 == lon2)
    {
        /// The arc is on a meridian.
        if (lat1 > lat2)
        {
            std::swap(lat1, lat2);
            std::swap(trig1, trig2);
        }
    }
    else
    {
        /// From west to east.
        if (lon1 > lon2)
        {
            std::swap(lon1, lon2);
            std::swap(lat1, lat2);
            std::swap(trig1, trig2);
        }

        /// The shorter way is across the antimeridian.
        if (std::fabs(lon1 - lon2) > 180.0)
        {
            lon1 += 360.0;
            std::swap(lon1, lon2);
            std::swap(lat1, lat2);
            std::swap(trig1, trig2);
        }
    }

    /// The azimuths of the arc at both ends.
    const Float64 dlon = lon2 * degrees_to_radians - lon1 * degrees_to_radians;
    const Float64 cos_dlon = std::cos(dlon);
    const Float64 sin_dlon = std::sin(dlon);

    Float64 azimuth1 = std::atan2(sin_dlon * trig2.cos_lat, trig1.cos_lat * trig2.sin_lat - trig1.sin_lat * trig2.cos_lat * cos_dlon);
    Float64 azimuth2 = std::atan2(sin_dlon * trig1.cos_lat, trig2.sin_lat * trig1.cos_lat * cos_dlon - trig2.cos_lat * trig1.sin_lat);

    if (lat1 > lat2)
    {
        std::swap(lat1, lat2);
        std::swap(trig1, trig2);
        std::swap(azimuth1, azimuth2);
    }

    /// If the arc goes through the east or the west direction, it passes the point of its great circle
    /// that is the closest to a pole: its latitude is beyond the latitudes of the ends.
    const bool contains_vertex = azimuth1 < azimuth2 ? (azimuth1 < half_pi && half_pi < azimuth2) : (azimuth1 > half_pi && half_pi > azimuth2);
    if (contains_vertex)
    {
        const Float64 vertex_latitude = std::acos(std::fabs(trig1.cos_lat * std::sin(azimuth1)));
        if (lat1 + lat2 < 0)
        {
            const Float64 lat_min = -vertex_latitude * radians_to_degrees;
            if (lat1 > lat_min)
                lat1 = lat_min;
        }
        else
        {
            const Float64 lat_max = vertex_latitude * radians_to_degrees;
            if (lat2 < lat_max)
                lat2 = lat_max;
        }
    }

    box.min_corner = Point(lon1, lat1);
    box.max_corner = Point(lon2, lat2);
}

void SegmentEnvelope<Spherical>::expandSegment(Box & box, const Point & p1, const Point & p2)
{
    Box segment_box;
    assignSegment(segment_box, p1, p2);
    box = envelopeOfBoxes(segment_box, normalizedBox(box));
}

void SegmentEnvelope<Spherical>::assignChain(Box & box, const Point * points, size_t point_count, const Int8 /*directions*/[2])
{
    assignSegment(box, points[0], points[1]);
    for (size_t i = 1; i + 1 < point_count; ++i)
        expandSegment(box, points[i], points[i + 1]);
}

void SegmentEnvelope<Spherical>::expandBox(Box & box, const Box & other)
{
    box = envelopeOfBoxes(normalizedBox(other), normalizedBox(box));
}

}
