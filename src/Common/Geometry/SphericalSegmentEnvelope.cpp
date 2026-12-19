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

    [[nodiscard]] Float64 time() const { return is_start ? interval->left : interval->right; }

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
            intervals[count] = Interval{lon_left, 180.0};
            ++count;
            intervals[count] = Interval{-180.0, lon_right - 360.0};
            ++count;
        }
        else
        {
            intervals[count] = Interval{lon_left, lon_right};
            ++count;
        }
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
            Float64 gap_left = 0;
            Float64 gap_right = 0;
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

/// `Math::smaller` for finite numbers, without branches.
inline bool smallerFinite(Float64 a, Float64 b)
{
    const Float64 tolerance = std::numeric_limits<Float64>::epsilon() * std::max({std::fabs(a), std::fabs(b), 1.0});
    return (a < b) & (std::fabs(a - b) > tolerance);
}

/// The same for two plain boxes that together span less than a half of the globe: what `envelopeOfBoxes` comes to
/// when there is one interval of longitudes per box and no gap to look for. The result is in `box1`, and it is plain.
/// Returns false, and does nothing, if the boxes span more.
inline bool mergePlainBoxes(const Box & box0, Box & box1)
{
    const Float64 lon_min = smallerFinite(box1.min_corner.x, box0.min_corner.x) ? box1.min_corner.x : box0.min_corner.x;
    const Float64 lon_max = smallerFinite(box0.max_corner.x, box1.max_corner.x) ? box1.max_corner.x : box0.max_corner.x;
    if (smallerFinite(180.0, lon_max - lon_min))
        return false;

    const Float64 lat_min = smallerFinite(box1.min_corner.y, box0.min_corner.y) ? box1.min_corner.y : box0.min_corner.y;
    const Float64 lat_max = smallerFinite(box0.max_corner.y, box1.max_corner.y) ? box1.max_corner.y : box0.max_corner.y;
    box1.min_corner.x = lon_min;
    box1.min_corner.y = lat_min;
    box1.max_corner.x = lon_max;
    box1.max_corner.y = lat_max;
    return true;
}

/// The box that covers `box0` (in the canonical form) and `box1` (in any form), in `box1`.
void mergeBoxes(const Box & box0, Box & box1)
{
    if (!(isPlainBox(box0) && isPlainBox(box1) && mergePlainBoxes(box0, box1)))
        box1 = envelopeOfBoxes(box0, normalizedBox(box1));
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

/// It is seen from the signs of `y` and `x` unless the azimuth is very close to the right angle: the arctangent
/// is calculated only then. The margin is far above the error of `atan2`, and the right angle as a floating point
/// number differs from pi / 2 by much less, so the answer is always the one of the comparison of the calculated azimuth.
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

/** Whether an arc passes the point of its great circle that is the closest to a pole (the "vertex" of the circle)
  * is found from the azimuths of the arc at its ends: they are `atan2(y1, x1)` and `atan2(y2, x2)`, where
  *     y1 = sin(dlon) * cos(lat2),    x1 = cos(lat1) * sin(lat2) - sin(lat1) * cos(lat2) * cos(dlon),
  *     y2 = sin(dlon) * cos(lat1),    x2 = sin(lat2) * cos(lat1) * cos(dlon) - cos(lat2) * sin(lat1),
  * and the arc passes the vertex if one azimuth is less than the right angle and the other one is greater:
  * for an arc that goes to the east (`y1` and `y2` are positive), if `x1` and `x2` have different signs.
  *
  * The latitude of the vertex is needed only if the arc passes it, which is rare; the answer to "whether" is the same
  * as the comparison of the calculated azimuths as long as it is derived with a margin for every rounding on the way.
  * So it is found in the cheapest way that is certain, of three: from the differences of the coordinates alone,
  * from the functions of the latitudes with an approximate `cos(dlon)`, or with everything calculated.
  */

/// The first way. Mathematically `x1 = sin(dlat) + sin(lat1) * cos(lat2) * (1 - cos(dlon))` and
/// `x2 = sin(dlat) - sin(lat2) * cos(lat1) * (1 - cos(dlon))`, where `dlat = lat2 - lat1`. The products of the sine
/// and the cosine are within [-1, 1], `1 - cos(dlon)` is at most `dlon^2 / 2`, and `|sin(dlat)|` is at least
/// `0.66 * |dlat|` up to 1.5 radians. So if `|dlat|` is large enough against `dlon^2`, both `x1` and `x2` have
/// the sign of `dlat`: the arc is too steep to pass the vertex. The terms on the right are the margin that keeps
/// the azimuths away from the right angle (`y` is at most `dlon`), and the rounding errors of the calculated `x`.
/// The arguments: the difference of the longitudes in radians, the latitudes in degrees, both far from the poles.
inline bool isSteepArc(Float64 dlon, Float64 lat1, Float64 lat2)
{
    const Float64 dlat = std::fabs(lat2 * degrees_to_radians - lat1 * degrees_to_radians);
    return (dlon > 1e-200) & (dlon < 1.0) & (dlat < 1.5) & (0.6 * dlat > dlon * (0.5 * dlon + 1.01e-6) + 4e-15);
}

/// An arc along the equator does not pass the vertex either: the sines of both latitudes are zeros, so `x1` and `x2`
/// are zeros, and both azimuths are the arctangent of a positive number over zero: the right angle exactly.
inline bool isEquatorArc(Float64 dlon, Float64 lat1, Float64 lat2)
{
    return (lat1 == 0) & (lat2 == 0) & (dlon > 1e-200) & (dlon < 3.0);
}

/** The box of a chain of arcs, if every arc of it is simple: far from the antimeridian and from the poles, and on a meridian
  * or steep or on the equator, so that its box is the box of its ends; and if all the arcs go the same way in each coordinate,
  * as the arcs of a section do. Almost every chain is like this. Returns false if the chain is not: then it is calculated
  * the general way.
  *
  * The box of such a chain is known from its ends. `mergePlainBoxes` keeps a coordinate of the box if it is beyond
  * the one of the next arc by more than a tolerance, and takes the one of the arc otherwise; the tolerance is below
  * `certain_difference` for coordinates of this range. On the side where the chain goes to, every arc is beyond the box,
  * so the box gets the coordinate of the last point. On the side where it comes from, the box keeps the coordinate
  * of the first point if the first arc is longer than the tolerance (the next ones only go further); if it is not,
  * the result depends on every step, and the chain is left to the general way. If the arcs do not move in a coordinate
  * (the differences are zero, but the zeros can differ in sign), the box takes the coordinates of every next arc,
  * so it ends with the ones of the last arc.
  *
  * The loop only checks the arcs: it has no calls and no branches on the data, and it is the main work of making
  * the sections of a ring.
  */
ALWAYS_INLINE bool assignChainOfSimpleArcs(Box & box, const Point * points, size_t point_count)
{
    constexpr Float64 certain_difference = 4e-14;

    const Float64 x0 = points[0].x;
    const Float64 y0 = points[0].y;
    const Float64 x1 = points[1].x;
    const Float64 y1 = points[1].y;

    /// Where the first arc goes; the others have to go the same way.
    const bool is_eastward = x1 > x0;
    const bool is_westward = x1 < x0;
    const bool is_northward = y1 > y0;
    const bool is_southward = y1 < y0;

    bool is_simple = (x0 > -179.0) & (x0 < 179.0) & (y0 > -89.0) & (y0 < 89.0);

    Float64 previous_x = x0;
    Float64 previous_y = y0;
    Float64 previous_lon = x0 * degrees_to_radians;
    Float64 previous_lat = y0 * degrees_to_radians;
    for (size_t i = 1; i < point_count; ++i)
    {
        const Float64 x = points[i].x;
        const Float64 y = points[i].y;
        const Float64 lon = x * degrees_to_radians;
        const Float64 lat = y * degrees_to_radians;

        /// As in `isSteepArc` and `isEquatorArc`.
        const Float64 dlon = std::fabs(lon - previous_lon);
        const Float64 dlat = std::fabs(lat - previous_lat);
        const bool is_in_range = (dlon > 1e-200) & (dlon < 1.0);
        const bool is_meridian = x == previous_x;
        const bool is_steep = is_in_range & (dlat < 1.5) & (0.6 * dlat > dlon * (0.5 * dlon + 1.01e-6) + 4e-15);
        const bool is_equator = is_in_range & (y == 0) & (previous_y == 0);

        const bool is_plain = (x > -179.0) & (x < 179.0) & (y > -89.0) & (y < 89.0);
        const bool goes_same_way = ((x > previous_x) == is_eastward) & ((x < previous_x) == is_westward)
            & ((y > previous_y) == is_northward) & ((y < previous_y) == is_southward);

        is_simple &= is_plain & goes_same_way & (is_meridian | is_steep | is_equator);

        previous_x = x;
        previous_y = y;
        previous_lon = lon;
        previous_lat = lat;
    }

    if (!is_simple)
        return false;

    /// With more than one arc there are merges, and the first arc has to be longer than the tolerance where it moves.
    const size_t last = point_count - 1;
    if (last >= 2)
    {
        const bool is_certain_x = !(is_eastward | is_westward) | (std::fabs(x1 - x0) > certain_difference);
        const bool is_certain_y = !(is_northward | is_southward) | (std::fabs(y1 - y0) > certain_difference);
        if (!(is_certain_x & is_certain_y))
            return false;
    }

    const Point & before_end = points[last - 1];
    const Point & chain_end = points[last];

    Float64 min_x = before_end.x;
    Float64 max_x = chain_end.x;
    if (is_eastward)
        min_x = x0;
    else if (is_westward)
    {
        min_x = chain_end.x;
        max_x = x0;
    }

    /// The latitudes of an arc along a parallel are in the order of its ends from west to east.
    Float64 min_y = is_westward ? chain_end.y : before_end.y;
    Float64 max_y = is_westward ? before_end.y : chain_end.y;
    if (is_northward)
    {
        min_y = y0;
        max_y = chain_end.y;
    }
    else if (is_southward)
    {
        min_y = chain_end.y;
        max_y = y0;
    }

    /// The longitudes together stay within a half of the globe (the general way looks for the shorter side then).
    if (!(max_x - min_x < 179.0))
        return false;

    box.min_corner = Point(min_x, min_y);
    box.max_corner = Point(max_x, max_y);
    return true;
}

/// The same for one arc, which is what many sections of small polygons are: nothing to check between arcs,
/// and the box is the box of the ends (with the order of equal coordinates as in `assignArc`).
ALWAYS_INLINE bool assignSimpleArc(Box & box, const Point & p0, const Point & p1)
{
    const Float64 x0 = p0.x;
    const Float64 y0 = p0.y;
    const Float64 x1 = p1.x;
    const Float64 y1 = p1.y;

    const bool is_plain = (x0 > -179.0) & (x0 < 179.0) & (x1 > -179.0) & (x1 < 179.0)
        & (y0 > -89.0) & (y0 < 89.0) & (y1 > -89.0) & (y1 < 89.0);

    const Float64 dlon = std::fabs(x1 * degrees_to_radians - x0 * degrees_to_radians);
    const Float64 dlat = std::fabs(y1 * degrees_to_radians - y0 * degrees_to_radians);
    const bool is_in_range = (dlon > 1e-200) & (dlon < 1.0);
    const bool is_meridian = x0 == x1;
    const bool is_steep = is_in_range & (dlat < 1.5) & (0.6 * dlat > dlon * (0.5 * dlon + 1.01e-6) + 4e-15);
    const bool is_equator = is_in_range & (y0 == 0) & (y1 == 0);
    if (!(is_plain & (is_meridian | is_steep | is_equator)))
        return false;

    const bool is_westward = x0 > x1;
    const Float64 west_lat = is_westward ? y1 : y0;
    const Float64 east_lat = is_westward ? y0 : y1;
    const bool is_southward = west_lat > east_lat;
    box.min_corner = Point(is_westward ? x1 : x0, is_southward ? east_lat : west_lat);
    box.max_corner = Point(is_westward ? x0 : x1, is_southward ? west_lat : east_lat);
    return true;
}

bool assignArc(Box & box, const Point & p1, const Point & p2);

/// The box of a chain of arcs the general way: the box of the first arc, extended with every next arc.
NO_INLINE void assignChainOfAnyArcs(Box & box, const Point * points, size_t point_count)
{
    bool box_is_plain = assignArc(box, points[0], points[1]);
    for (size_t i = 1; i + 1 < point_count; ++i)
    {
        Box segment_box;
        const bool segment_is_plain = assignArc(segment_box, points[i], points[i + 1]);
        if (!(box_is_plain && segment_is_plain && mergePlainBoxes(segment_box, box)))
        {
            box = envelopeOfBoxes(segment_box, normalizedBox(box));
            box_is_plain = isPlainBox(box);
        }
    }
}

/// The box of the arc between two points. Returns whether the box is plain (see `isPlainBox`).
bool assignArc(Box & box, const Point & p1, const Point & p2)
{
    Float64 lon1 = p1.x;
    Float64 lat1 = p1.y;
    Float64 lon2 = p2.x;
    Float64 lat2 = p2.y;

    /// The points of the ends, as they follow the coordinates through the swaps below: for the functions of their latitudes.
    const Point * end1 = &p1;
    const Point * end2 = &p2;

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

    const bool is_meridian = lon1 == lon2;
    if (is_meridian)
    {
        if (lat1 > lat2)
        {
            std::swap(lat1, lat2);
            std::swap(end1, end2);
        }
    }
    else
    {
        /// From west to east.
        if (lon1 > lon2)
        {
            std::swap(lon1, lon2);
            std::swap(lat1, lat2);
            std::swap(end1, end2);
        }

        /// The shorter way is across the antimeridian.
        if (std::fabs(lon1 - lon2) > 180.0)
        {
            lon1 += 360.0;
            std::swap(lon1, lon2);
            std::swap(lat1, lat2);
            std::swap(end1, end2);
        }
    }

    const Float64 dlon = lon2 * degrees_to_radians - lon1 * degrees_to_radians;

    /// If the arc passes the vertex, the azimuth of the arc at its end with the lower latitude, and the cosine of that latitude.
    bool contains_vertex = false;
    Float64 azimuth = 0;
    Float64 cos_lat = 0;

    /// An arc on a meridian does not pass the vertex (`dlon` is zero, so `y1` and `y2` are zeros of the same sign, and
    /// `x1` and `x2` are the same number, if the cosines of the latitudes are positive: the azimuths are equal).
    /// The cosine of a latitude that is far from the poles is positive.
    if (!(is_plain && (is_meridian || isSteepArc(dlon, lat1, lat2) || isEquatorArc(dlon, lat1, lat2))))
    {
        const LatitudeTrig trig1 = latitudeTrig(*end1);
        const LatitudeTrig trig2 = latitudeTrig(*end2);
        const bool has_positive_cosines = trig1.cos_lat > 0 && trig2.cos_lat > 0;

        if (!(is_meridian && has_positive_cosines))
        {
            /// The second way: `x1` and `x2` with `cos(dlon)` from the first terms of its series. They differ from
            /// the ones with the calculated cosine by less than the first two terms of the tolerance, and the third
            /// term keeps the azimuths away from the right angle.
            bool is_decided = false;
            if (dlon > 1e-200 && dlon < 1.0 && has_positive_cosines)
            {
                const Float64 dlon2 = dlon * dlon;
                const Float64 cos_dlon = 1 - dlon2 * (0.5 - dlon2 * (1.0 / 24 - dlon2 * (1.0 / 720)));
                const Float64 tolerance = dlon2 * dlon2 * dlon2 * dlon2 * 2.6e-5 + 2e-15 + dlon * 1.01e-6;
                const Float64 x1 = trig1.cos_lat * trig2.sin_lat - trig1.sin_lat * trig2.cos_lat * cos_dlon;
                const Float64 x2 = trig2.sin_lat * trig1.cos_lat * cos_dlon - trig2.cos_lat * trig1.sin_lat;
                if ((x1 > tolerance || x1 < -tolerance) && (x2 > tolerance || x2 < -tolerance))
                {
                    is_decided = true;
                    contains_vertex = (x1 > 0) != (x2 > 0);
                }
            }

            /// The third way, and the azimuth for the latitude of the vertex.
            if (!is_decided || contains_vertex)
            {
                const Float64 cos_dlon = std::cos(dlon);
                const Float64 sin_dlon = std::sin(dlon);

                const Float64 y1 = sin_dlon * trig2.cos_lat;
                const Float64 x1 = trig1.cos_lat * trig2.sin_lat - trig1.sin_lat * trig2.cos_lat * cos_dlon;
                const Float64 y2 = sin_dlon * trig1.cos_lat;
                const Float64 x2 = trig2.sin_lat * trig1.cos_lat * cos_dlon - trig2.cos_lat * trig1.sin_lat;

                if (!is_decided)
                {
                    const AzimuthSide side1 = compareAzimuthWithRightAngle(y1, x1);
                    const AzimuthSide side2 = compareAzimuthWithRightAngle(y2, x2);
                    contains_vertex = (side1.is_less && side2.is_greater) || (side1.is_greater && side2.is_less);
                }

                if (contains_vertex)
                {
                    const bool is_second_lower = lat1 > lat2;
                    azimuth = is_second_lower ? std::atan2(y2, x2) : std::atan2(y1, x1);
                    cos_lat = is_second_lower ? trig2.cos_lat : trig1.cos_lat;
                }
            }
        }
    }

    if (lat1 > lat2)
        std::swap(lat1, lat2);

    if (contains_vertex)
    {
        /// The latitude of the arc goes beyond the latitudes of its ends, up to the latitude of the vertex.
        const Float64 vertex_latitude = std::acos(std::fabs(cos_lat * std::sin(azimuth)));
        if (lat1 + lat2 < 0)
        {
            /// The latitude of the end is the first argument: it is kept when the two are equal or not comparable.
            const Float64 lat_min = -vertex_latitude * radians_to_degrees;
            lat1 = std::min(lat1, lat_min);
        }
        else
        {
            const Float64 lat_max = vertex_latitude * radians_to_degrees;
            lat2 = std::max(lat2, lat_max);
        }
    }

    box.min_corner = Point(lon1, lat1);
    box.max_corner = Point(lon2, lat2);

    /// The longitudes are in order here; the second one is greater than 180 if the arc goes across the antimeridian,
    /// and the latitudes can be the ones of the vertex.
    return is_plain && lon2 < 179.0 && lat1 > -89.0 && lat2 < 89.0;
}

}

bool SegmentEnvelope<Spherical>::disjointLongitudes(const Box & box1, const Box & box2)
{
    const Float64 b1_min = box1.min_corner.x;
    const Float64 b1_max = box1.max_corner.x;
    const Float64 b2_min = box2.min_corner.x;
    const Float64 b2_max = box2.max_corner.x;

    const Float64 width1 = b1_max - b1_min;
    const Float64 width2 = b2_max - b2_min;

    /// A box that goes around the globe has all the longitudes.
    if (!(width1 < 360.0 && width2 < 360.0))
        return false;

    /// The second box is moved by whole turns to start to the east of the start of the first one.
    const Float64 b2_min_moved = b1_min + Detail::longitudeDistanceUnsigned(b1_min, b2_min);
    Float64 b2_max_moved = b2_min_moved - 360.0 + width2;

    /// If the moved end is almost where it was, it is taken as it was.
    if (std::fabs(b2_max_moved - b2_max) < 180.0)
        b2_max_moved = b2_max;

    /// The second box starts after the end of the first one, and ends before the first one starts.
    return b2_min_moved > b1_max && b2_max_moved < b1_min;
}

void SegmentEnvelope<Spherical>::assignSegment(Box & box, const Point & p1, const Point & p2)
{
    assignArc(box, p1, p2);
}

void SegmentEnvelope<Spherical>::expandSegment(Box & box, const Point & p1, const Point & p2)
{
    Box segment_box;
    assignArc(segment_box, p1, p2);
    mergeBoxes(segment_box, box);
}

void SegmentEnvelope<Spherical>::assignChain(Box & box, const Point * points, size_t point_count, const Int8 /*directions*/[2])
{
    if (point_count == 2)
    {
        if (likely(assignSimpleArc(box, points[0], points[1])))
            return;
    }
    else if (likely(assignChainOfSimpleArcs(box, points, point_count)))
        return;

    assignChainOfAnyArcs(box, points, point_count);
}

void SegmentEnvelope<Spherical>::expandBox(Box & box, const Box & other)
{
    if (!(isPlainBox(other) && isPlainBox(box) && mergePlainBoxes(other, box)))
        box = envelopeOfBoxes(normalizedBox(other), normalizedBox(box));
}

}
