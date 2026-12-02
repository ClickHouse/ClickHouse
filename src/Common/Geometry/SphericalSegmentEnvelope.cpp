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

/// A box that is far from the antimeridian and from the poles, with its longitudes in order (this is what almost every
/// box is). It is in the canonical form already, and none of the special cases below applies to it.
bool isPlainBox(const Box & box)
{
    return box.min_corner.x > -179.0 && box.max_corner.x < 179.0 && box.min_corner.x <= box.max_corner.x
        && box.min_corner.y > -89.0 && box.min_corner.y < 89.0 && box.max_corner.y > -89.0 && box.max_corner.y < 89.0;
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

    lon_min = normalizeLongitude(lon_min);
    lon_max = normalizeLongitude(lon_max);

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

/// The same for two plain boxes that together span less than a half of the globe: what `envelopeOfBoxes` comes to
/// when there is one interval of longitudes per box and no gap to look for. Returns false if it is not the case.
bool envelopeOfPlainBoxes(const Box & box0, const Box & box1, Box & result)
{
    if (!isPlainBox(box0) || !isPlainBox(box1))
        return false;

    const Float64 lon_min = Math::smaller(box1.min_corner.x, box0.min_corner.x) ? box1.min_corner.x : box0.min_corner.x;
    const Float64 lon_max = Math::smaller(box0.max_corner.x, box1.max_corner.x) ? box1.max_corner.x : box0.max_corner.x;
    if (Math::larger(lon_max - lon_min, 180.0))
        return false;

    const Float64 lat_min = Math::smaller(box1.min_corner.y, box0.min_corner.y) ? box1.min_corner.y : box0.min_corner.y;
    const Float64 lat_max = Math::smaller(box0.max_corner.y, box1.max_corner.y) ? box1.max_corner.y : box0.max_corner.y;
    result = Box(Point(lon_min, lat_min), Point(lon_max, lat_max));
    return true;
}

/// The cosine and the sine of the latitude of a point.
struct LatitudeTrig
{
    Float64 cos_lat;
    Float64 sin_lat;
};

LatitudeTrig latitudeTrig(const Point & point)
{
    const SphericalTrig trig = sphericalTrig(point);
    return LatitudeTrig{trig.cos_lat, trig.sin_lat};
}

/// How the azimuth `atan2(y, x)` compares with the right angle (the direction to the east).
struct AzimuthSide
{
    bool is_less;
    bool is_greater;
};

/// The box of an arc only needs to know on which side of the east direction the arc leaves each of its ends,
/// and that is seen from the signs of `y` and `x` unless the azimuth is very close to the right angle:
/// the arctangent is calculated only then. The margin is far above the error of `atan2`, and the right angle
/// as a floating point number differs from pi / 2 by much less, so the answer is always the one of the comparison
/// of the calculated azimuth.
AzimuthSide compareAzimuthWithRightAngle(Float64 y, Float64 x)
{
    if (y > 0)
    {
        const Float64 margin = y * 1e-6;
        if (x > margin)
            return AzimuthSide{true, false};
        if (x < -margin)
            return AzimuthSide{false, true};
    }
    else if (y < 0 && x == x)
    {
        /// To the west: the azimuth is negative.
        return AzimuthSide{true, false};
    }

    const Float64 azimuth = std::atan2(y, x);
    return AzimuthSide{azimuth < half_pi, azimuth > half_pi};
}

/// The box of the arc between two points, given the functions of their latitudes.
void assignArc(Box & box, const Point & p1, const LatitudeTrig & p1_trig, const Point & p2, const LatitudeTrig & p2_trig)
{
    Float64 lon1 = p1.x;
    Float64 lat1 = p1.y;
    Float64 lon2 = p2.x;
    Float64 lat2 = p2.y;

    /// The functions of the latitudes follow the ends through the swaps below.
    LatitudeTrig trig1 = p1_trig;
    LatitudeTrig trig2 = p2_trig;

    /// The ends with the longitudes in (-180, 180]; a pole has the longitude zero, and an arc to a pole goes along
    /// the meridian of its other end. Far from the antimeridian and from the poles there is nothing to do.
    const bool is_plain = lon1 > -179.0 && lon1 < 179.0 && lon2 > -179.0 && lon2 < 179.0
        && lat1 > -89.0 && lat1 < 89.0 && lat2 > -89.0 && lat2 < 89.0;
    if (!is_plain)
    {
        lon1 = normalizeLongitude(lon1);
        const bool is_pole1 = Math::equals(std::fabs(lat1), 90.0);
        if (is_pole1)
            lon1 = 0;

        lon2 = normalizeLongitude(lon2);
        const bool is_pole2 = Math::equals(std::fabs(lat2), 90.0);
        if (is_pole2)
            lon2 = 0;

        if (is_pole1 && is_pole2)
        {
            lon1 = 0;
            lon2 = 0;
        }
        else if (is_pole1)
            lon1 = lon2;
        else if (is_pole2)
            lon2 = lon1;
    }

    if (lon1 == lon2)
    {
        /// The arc is on a meridian.
        if (lat1 > lat2)
        {
            std::swap(lat1, lat2);
            std::swap(trig1, trig2);
        }

        /// It does not reach beyond the latitudes of its ends. (The calculation below gives the same: the difference
        /// of the longitudes is zero, so both azimuths are the arctangent of the same pair of numbers, as long as
        /// the cosines of the latitudes have the same sign.)
        if (trig1.cos_lat > 0 && trig2.cos_lat > 0)
        {
            box.min_corner = Point(lon1, lat1);
            box.max_corner = Point(lon2, lat2);
            return;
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

    /// The azimuths of the arc at both ends are the arctangents of these pairs.
    const Float64 dlon = lon2 * degrees_to_radians - lon1 * degrees_to_radians;
    const Float64 cos_dlon = std::cos(dlon);
    const Float64 sin_dlon = std::sin(dlon);

    const Float64 azimuth1_y = sin_dlon * trig2.cos_lat;
    const Float64 azimuth1_x = trig1.cos_lat * trig2.sin_lat - trig1.sin_lat * trig2.cos_lat * cos_dlon;
    const Float64 azimuth2_y = sin_dlon * trig1.cos_lat;
    const Float64 azimuth2_x = trig2.sin_lat * trig1.cos_lat * cos_dlon - trig2.cos_lat * trig1.sin_lat;

    /// If the arc goes through the east or the west direction (one azimuth is less than the right angle, and the other
    /// one is greater), it passes the point of its great circle that is the closest to a pole: its latitude is beyond
    /// the latitudes of the ends.
    const AzimuthSide side1 = compareAzimuthWithRightAngle(azimuth1_y, azimuth1_x);
    const AzimuthSide side2 = compareAzimuthWithRightAngle(azimuth2_y, azimuth2_x);
    const bool contains_vertex = (side1.is_less && side2.is_greater) || (side1.is_greater && side2.is_less);

    /// The latitude of that point is calculated from the end with the lower latitude.
    const bool is_second_lower = lat1 > lat2;
    if (is_second_lower)
        std::swap(lat1, lat2);

    if (contains_vertex)
    {
        const Float64 azimuth = is_second_lower ? std::atan2(azimuth2_y, azimuth2_x) : std::atan2(azimuth1_y, azimuth1_x);
        const Float64 cos_lat = is_second_lower ? trig2.cos_lat : trig1.cos_lat;
        const Float64 vertex_latitude = std::acos(std::fabs(cos_lat * std::sin(azimuth)));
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

}

void SegmentEnvelope<Spherical>::assignSegment(Box & box, const Point & p1, const Point & p2)
{
    assignArc(box, p1, latitudeTrig(p1), p2, latitudeTrig(p2));
}

void SegmentEnvelope<Spherical>::expandSegment(Box & box, const Point & p1, const Point & p2)
{
    Box segment_box;
    assignSegment(segment_box, p1, p2);
    if (!envelopeOfPlainBoxes(segment_box, box, box))
        box = envelopeOfBoxes(segment_box, normalizedBox(box));
}

void SegmentEnvelope<Spherical>::assignChain(Box & box, const Point * points, size_t point_count, const Int8 /*directions*/[2])
{
    /// Every point but the ends of the chain is an end of two arcs.
    LatitudeTrig trig = latitudeTrig(points[0]);
    LatitudeTrig next_trig = latitudeTrig(points[1]);
    assignArc(box, points[0], trig, points[1], next_trig);
    for (size_t i = 1; i + 1 < point_count; ++i)
    {
        trig = next_trig;
        next_trig = latitudeTrig(points[i + 1]);

        Box segment_box;
        assignArc(segment_box, points[i], trig, points[i + 1], next_trig);
        if (!envelopeOfPlainBoxes(segment_box, box, box))
            box = envelopeOfBoxes(segment_box, normalizedBox(box));
    }
}

void SegmentEnvelope<Spherical>::expandBox(Box & box, const Box & other)
{
    if (!envelopeOfPlainBoxes(other, box, box))
        box = envelopeOfBoxes(normalizedBox(other), normalizedBox(box));
}

}
