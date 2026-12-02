#include <Common/Geometry/Distance.h>

#include <Common/Exception.h>
#include <Common/Geometry/Math.h>
#include <Common/Geometry/Relate.h>
#include <Common/Geometry/Side.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <numbers>
#include <span>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace Geo
{

namespace
{

/** The bounding boxes and the centroids that the bulk loading (packing) of the R-tree of Boost.Geometry computes
  * for the values of the tree (points or segments) and for its nodes. The packing orders the values by the centroids
  * and splits them by the boxes, and a query walks the tree in the order of the distances to the boxes of the nodes,
  * so every bit of these numbers matters: the functions reproduce the results of Boost.Geometry bit for bit.
  *
  * `Bounds<Cartesian>` is the minimum and the maximum of the coordinates.
  *
  * `Bounds<Spherical>` (degrees; `x` is the longitude, `y` is the latitude) is irregular, and the irregularities are
  * part of the results. A box takes the longitudes from its min to the east up to its max; max can be greater than 180.
  * No function brings its result to a canonical form, so the form of a box depends on the function that made it:
  *
  * - `ofPoint`, `ofBox`: the coordinates as they are. A longitude of 190 remains 190, the longitude of a pole is kept.
  *   The centroids are of the coordinates as they are too: `centroidOfSegment` is the mean of the coordinates
  *   of the endpoints, also for a segment that crosses the antimeridian.
  *
  * - `ofSegment`: the endpoints are normalized first: the longitude is brought to (-180, 180], and a pole takes
  *   the longitude of the other endpoint (both are 0 if both are poles). If these longitudes differ by at most 180,
  *   the box is from the lesser to the greater one: -180 < min <= max <= 180. Otherwise the segment crosses
  *   the antimeridian, and the box is from the greater one to the lesser one plus 360: 0 < min <= 180 < max <= 360.
  *   In both cases max - min <= 180. The latitudes include the vertex of the great circle if the segment goes through it.
  *
  * - `expandByPoint`: the box is normalized first, in place, even if nothing else changes (see `normalizeBox`),
  *   then it grows up to the normalized point in the direction where it grows less, which can make it
  *   [point, max + 360] or [min, point + 360]. The result: -180 <= min <= 180, min <= max <= 540, max - min <= 360.
  *
  * - `expandByBox`, and `expandBySegment`, which is `expandByBox` with `ofSegment`: both boxes are normalized and cut
  *   at the antimeridian, and the result is either the range from the least to the greatest of their longitudes,
  *   -180 <= min <= max <= 180, or, if that is longer than 180 and the longest gap between the boxes is longer than
  *   the gap around the antimeridian, the range around the antimeridian from the east end of that gap to its west end:
  *   -180 < min <= 180 < max <= 540, max - min <= 360. If both boxes are poles, the result is [0, 0].
  *   Of ends that are equal within the tolerance, the end of the other box is taken, for the latitudes as well,
  *   so a box can even shrink by a few units in the last place.
  *
  * A whole turn is [-180, 180], and min is -180 only there. But two boxes that lack a few units in the last place
  * to a whole turn give [min, min + 360] with some other min, such as [180, 540].
  */
namespace RTreeBounds
{

template <typename CS>
struct Bounds;


template <>
struct Bounds<Cartesian>
{
    static Box ofPoint(const Point & point) { return Box{point, point}; }

    /// `std::min` and `std::max` return the first argument if the arguments are equal:
    /// it tells which of the zeros of different signs is taken.
    static Box ofSegment(const Point & p1, const Point & p2)
    {
        return Box{Point(std::min(p1.x, p2.x), std::min(p1.y, p2.y)), Point(std::max(p1.x, p2.x), std::max(p1.y, p2.y))};
    }

    static Box ofBox(const Box & box) { return box; }

    static void expandByPoint(Box & box, const Point & point)
    {
        expandCoordinate(box.min_corner.x, box.max_corner.x, point.x);
        expandCoordinate(box.min_corner.y, box.max_corner.y, point.y);
    }

    static void expandBySegment(Box & box, const Point & p1, const Point & p2)
    {
        /// The box of the segment is made here in another way than in `ofSegment`: the first point, expanded by the second one.
        Box envelope{p1, p1};
        expandByPoint(envelope, p2);
        expandByBox(box, envelope);
    }

    /// Both corners of the other box are compared with both corners of the box.
    static void expandByBox(Box & box, const Box & other)
    {
        expandByPoint(box, other.min_corner);
        expandByPoint(box, other.max_corner);
    }

    static Point centroidOfPoint(const Point & point) { return point; }

    static Point centroidOfSegment(const Point & p1, const Point & p2)
    {
        return Point((p1.x + p2.x) / 2, (p1.y + p2.y) / 2);
    }

    static void expandCoordinate(Float64 & min, Float64 & max, Float64 value)
    {
        if (value < min)
            min = value;
        if (value > max)
            max = value;
    }
};


template <>
struct Bounds<Spherical>
{
    static Box ofPoint(const Point & point) { return Box{point, point}; }

    static Box ofSegment(const Point & p1, const Point & p2)
    {
        Float64 lon1 = p1.x;
        Float64 lat1 = p1.y;
        Float64 lon2 = p2.x;
        Float64 lat2 = p2.y;

        bool is_pole1 = normalizePoint(lon1, lat1);
        bool is_pole2 = normalizePoint(lon2, lat2);

        /// Every meridian goes through a pole: the pole takes the longitude of the other endpoint.
        /// If both endpoints are poles, their longitudes are zeros already.
        if (is_pole1 && !is_pole2)
            lon1 = lon2;
        else if (!is_pole1 && is_pole2)
            lon2 = lon1;

        if (lon1 == lon2)
        {
            /// The segment is on a meridian. Only the latitudes are swapped:
            /// the longitudes can be zeros of different signs, and they remain in the order of the endpoints.
            if (lat1 > lat2)
                std::swap(lat1, lat2);

            /// The cosines of latitudes in [-90, 90] are positive, see `segmentEnvelope`.
            if (std::fabs(lat1) <= 90.0 && std::fabs(lat2) <= 90.0)
                return Box{Point(lon1, lat1), Point(lon2, lat2)};
        }
        else
        {
            if (lon1 > lon2)
            {
                std::swap(lon1, lon2);
                std::swap(lat1, lat2);
            }

            /// The shorter arc crosses the antimeridian: it goes from the eastern endpoint to the western one, moved by a turn.
            if (std::fabs(lon1 - lon2) > 180.0)
            {
                lon1 += 360.0;
                std::swap(lon1, lon2);
                std::swap(lat1, lat2);
            }
        }

        Float64 lat1_rad = lat1 * degrees_to_radians;
        Float64 lat2_rad = lat2 * degrees_to_radians;
        return segmentEnvelope(
            lon1, lat1, lon2, lat2,
            lon2 * degrees_to_radians - lon1 * degrees_to_radians,
            std::sin(lat1_rad), std::cos(lat1_rad), std::sin(lat2_rad), std::cos(lat2_rad));
    }

    static Box ofBox(const Box & box) { return box; }

    static void expandByPoint(Box & box, const Point & point)
    {
        Float64 point_lon = point.x;
        Float64 point_lat = point.y;
        bool point_is_pole = normalizePoint(point_lon, point_lat);

        if (isInverse(box))
        {
            /// The only place where coordinates are converted to radians and back: it changes the last bits.
            Float64 lon = point_lon * degrees_to_radians * radians_to_degrees;
            Float64 lat = point_lat * degrees_to_radians * radians_to_degrees;
            box = Box{Point(lon, lat), Point(lon, lat)};
            return;
        }

        normalizeBox(box);

        Float64 & lon_min = box.min_corner.x;
        Float64 & lat_min = box.min_corner.y;
        Float64 & lon_max = box.max_corner.x;
        Float64 & lat_max = box.max_corner.y;

        /// A pole has no longitude: only the latitudes change. The order of the arguments of `std::min` and `std::max`
        /// differs between the branches, and it matters for zeros of different signs.
        if (point_is_pole)
        {
            lat_min = std::min(point_lat, lat_min);
            lat_max = std::max(point_lat, lat_max);
            return;
        }

        /// The box is a pole: it takes the longitude of the point.
        if (Math::equals(lat_min, lat_max) && isPole(lat_min))
        {
            lon_min = point_lon;
            lon_max = point_lon;
            lat_min = std::min(point_lat, lat_min);
            lat_max = std::max(point_lat, lat_max);
            return;
        }

        lat_min = std::min(lat_min, point_lat);
        lat_max = std::max(lat_max, point_lat);

        if (Math::smaller(point_lon, lon_min))
        {
            /// The point is to the west of the box, or to the east of it after a turn:
            /// if it is not inside then, the box grows in the direction where it grows less.
            Float64 point_lon_shifted = point_lon + 360.0;
            if (Math::larger(point_lon_shifted, lon_max))
            {
                if (Math::smaller(lon_min - point_lon, point_lon_shifted - lon_max))
                    lon_min = point_lon;
                else
                    lon_max = point_lon_shifted;
            }
        }
        else if (Math::larger(point_lon, lon_max))
        {
            if (lon_min < 0 && Math::larger(point_lon - lon_max, 360.0 - point_lon + lon_min))
            {
                lon_min = point_lon;
                lon_max += 360.0;
            }
            else
                lon_max = point_lon;
        }
    }

    static void expandByBox(Box & box, const Box & other)
    {
        /// The other box goes first: the order decides between values that are equal within the tolerance.
        Box boxes[2] = {other, box};
        bool is_inverse[2] = {isInverse(other), isInverse(box)};

        LongitudeInterval intervals[4];
        size_t num_intervals = 0;

        for (size_t i = 0; i < 2; ++i)
        {
            if (is_inverse[i])
                continue;

            normalizeBox(boxes[i]);

            /// A box that is a pole has no longitudes.
            if (equalsTo(boxes[i].min_corner.y, 90.0) || equalsTo(boxes[i].max_corner.y, -90.0))
                continue;

            Float64 left = boxes[i].min_corner.x;
            Float64 right = boxes[i].max_corner.x;
            if (Math::larger(right, 180.0))
            {
                /// The box crosses the antimeridian: it is cut in two.
                intervals[num_intervals++] = {left, 180.0};
                intervals[num_intervals++] = {-180.0, right - 360.0};
            }
            else
                intervals[num_intervals++] = {left, right};
        }

        /// The first of the least and the first of the greatest latitudes; "less" is with the tolerance,
        /// so the latitude of the other box is taken instead of an equal within the tolerance latitude of the box.
        Float64 lat_min = Math::smaller(boxes[1].min_corner.y, boxes[0].min_corner.y) ? boxes[1].min_corner.y : boxes[0].min_corner.y;
        Float64 lat_max = Math::smaller(boxes[0].max_corner.y, boxes[1].max_corner.y) ? boxes[1].max_corner.y : boxes[0].max_corner.y;

        Float64 lon_min = 0;
        Float64 lon_max = 0;
        if (num_intervals != 0)
        {
            size_t least = 0;
            size_t greatest = 0;
            for (size_t i = 1; i < num_intervals; ++i)
            {
                if (Math::smaller(intervals[i].left, intervals[least].left))
                    least = i;
                if (Math::smaller(intervals[greatest].right, intervals[i].right))
                    greatest = i;
            }
            lon_min = intervals[least].left;
            lon_max = intervals[greatest].right;

            /// The range from the least to the greatest longitude takes more than a half of the sphere:
            /// the range around the antimeridian, from the east end of the longest gap to its west end, can be shorter.
            if (Math::larger(lon_max - lon_min, 180.0))
            {
                Float64 gap_left;
                Float64 gap_right;
                Float64 gap = maximumGap(intervals, num_intervals, gap_left, gap_right);
                if (Math::larger(gap, 0.0))
                {
                    Float64 wrapped_gap = 360.0 + lon_min - lon_max;
                    if (Math::larger(gap, wrapped_gap))
                    {
                        lon_min = gap_right;
                        lon_max = gap_left + 360.0;
                    }
                }
            }
        }

        box = Box{Point(lon_min, lat_min), Point(lon_max, lat_max)};
    }

    static Point centroidOfPoint(const Point & point) { return point; }

    static Point centroidOfSegment(const Point & p1, const Point & p2)
    {
        return Point((p1.x + p2.x) / 2, (p1.y + p2.y) / 2);
    }


    /// The rest are the parts of the functions above.

    static constexpr Float64 half_pi = std::numbers::pi / 2;
    static constexpr Float64 degrees_to_radians = std::numbers::pi / 180.0;
    static constexpr Float64 radians_to_degrees = 180.0 / std::numbers::pi;

    /// 90 degrees in radians is the `Float64` that is the nearest to pi / 2 (it is less than pi / 2),
    /// so the cosine of a latitude in [-90, 90] is positive.
    static_assert(90.0 * degrees_to_radians == half_pi);

    /// `Math::equals(value, constant)` for a constant that is not large. If the values are not near,
    /// the tolerance, which is relative to the greatest of them, is less than the difference.
    static bool equalsTo(Float64 value, Float64 constant)
    {
        return std::fabs(value - constant) < 1.0 && Math::equals(value, constant);
    }

    static bool isPole(Float64 lat)
    {
        return equalsTo(std::fabs(lat), 90.0);
    }

    /// Brings a longitude to (-180, 180]. A longitude that is equal to -180 or 180 within the tolerance becomes 180,
    /// so the result is either 180 or is not equal to -180 or 180 within the tolerance.
    static void normalizeLongitude(Float64 & lon)
    {
        /// The longitude is inside (-180, 180) and is not near its ends.
        if (std::fabs(lon) < 179.0)
            return;

        if (Math::equals(std::fabs(lon), 180.0))
            lon = 180.0;
        else if (lon > 180.0)
        {
            lon = std::fmod(lon + 180.0, 360.0) - 180.0;
            if (Math::equals(lon, -180.0))
                lon = 180.0;
        }
        else if (lon < -180.0)
        {
            /// There is no check of the result here, unlike above, and none is needed: the longitudes are too sparse
            /// for the result to be that near to -180 or 180 without being 180.
            lon = std::fmod(lon - 180.0, 360.0) + 180.0;
        }
    }

    /// Normalizes the longitude of a point; the longitude of a pole is 0. Returns whether the point is a pole.
    /// The latitude is not checked and not changed, whatever it is.
    static bool normalizePoint(Float64 & lon, Float64 lat)
    {
        if (isPole(lat))
        {
            lon = 0;
            return true;
        }
        normalizeLongitude(lon);
        return false;
    }

    /// The box that `assign_inverse` of Boost.Geometry makes: an empty box that takes the bounds of whatever it is expanded by.
    /// The packing never has it, a box there starts from the first value of a node.
    static bool isInverse(const Box & box)
    {
        constexpr Float64 highest = std::numeric_limits<Float64>::max();
        constexpr Float64 lowest = std::numeric_limits<Float64>::lowest();
        return box.min_corner.x == highest && box.min_corner.y == highest && box.max_corner.x == lowest && box.max_corner.y == lowest;
    }

    /// Normalizes the longitudes of a box: [0, 0] for a box that is a pole, [-180, 180] if the box is a turn or more wide
    /// (it is checked before the longitudes are reduced), otherwise each longitude is brought to (-180, 180] and
    /// the maximum is moved by a turn if it is less than the minimum. It is not idempotent: the maximum of a box that crosses
    /// the antimeridian is reduced and moved back, and its last bits can change.
    static void normalizeBox(Box & box)
    {
        Float64 & lon_min = box.min_corner.x;
        Float64 & lon_max = box.max_corner.x;
        Float64 lat_min = box.min_corner.y;
        Float64 lat_max = box.max_corner.y;

        Float64 width = std::fabs(lon_min - lon_max);
        bool is_band = width >= 360.0 || equalsTo(width, 360.0);

        normalizeLongitude(lon_min);
        normalizeLongitude(lon_max);

        if ((equalsTo(lat_min, -90.0) && equalsTo(lat_max, -90.0)) || (equalsTo(lat_min, 90.0) && equalsTo(lat_max, 90.0)))
        {
            lon_min = 0;
            lon_max = 0;
        }
        else if (is_band)
        {
            lon_min = -180.0;
            lon_max = 180.0;
        }
        else if (lon_min > lon_max)
            lon_max += 360.0;
    }

    /// The box of a segment whose longitudes are found already: `lon1` and `lon2` are the longitudes of the box,
    /// the endpoints are in the same order, `dlon` is the difference of the longitudes in radians.
    /// The box contains the vertex of the great circle (the point of the extreme latitude) if the arc goes through it:
    /// if the azimuths of the arc at the endpoints are on the different sides of the east.
    static Box segmentEnvelope(
        Float64 lon1, Float64 lat1, Float64 lon2, Float64 lat2, Float64 dlon,
        Float64 sin_lat1, Float64 cos_lat1, Float64 sin_lat2, Float64 cos_lat2)
    {
        bool first_is_lower = !(lat1 > lat2);
        Box res{Point(lon1, first_is_lower ? lat1 : lat2), Point(lon2, first_is_lower ? lat2 : lat1)};

        /// A segment on a meridian. The sine of a zero is the zero, the cosine is one, so the azimuths at both endpoints are
        /// calculated from identical numbers, unless the cosines of the latitudes have different signs
        /// (and then the zeros have different signs), which requires a latitude out of [-90, 90].
        /// Equal azimuths are on the same side of the east.
        if (dlon == 0 && std::signbit(cos_lat1) == std::signbit(cos_lat2))
            return res;

        Float64 cos_dlon = std::cos(dlon);
        Float64 sin_dlon = std::sin(dlon);

        /// The azimuth at the first endpoint is `atan2(y1, x1)`, at the second one (of the same direction) is `atan2(y2, x2)`.
        Float64 y1 = sin_dlon * cos_lat2;
        Float64 x1 = cos_lat1 * sin_lat2 - sin_lat1 * cos_lat2 * cos_dlon;
        Float64 y2 = sin_dlon * cos_lat1;
        Float64 x2 = sin_lat2 * cos_lat1 * cos_dlon - cos_lat2 * sin_lat1;

        /// The azimuth at the endpoint of the lower latitude.
        Float64 azimuth;

        int side1 = azimuthSide(y1, x1);
        int side2 = azimuthSide(y2, x2);
        if (side1 != 0 && side2 != 0)
        {
            if (side1 == side2)
                return res;
            azimuth = first_is_lower ? std::atan2(y1, x1) : std::atan2(y2, x2);
        }
        else
        {
            Float64 azimuth1 = std::atan2(y1, x1);
            Float64 azimuth2 = std::atan2(y2, x2);
            if (!first_is_lower)
                std::swap(azimuth1, azimuth2);

            bool contains_east = azimuth1 < azimuth2
                ? (azimuth1 < half_pi && half_pi < azimuth2)
                : (azimuth1 > half_pi && half_pi > azimuth2);
            if (!contains_east)
                return res;
            azimuth = azimuth1;
        }

        /// The latitude of the vertex, by Clairaut's relation. Whether it is the northern or the southern vertex
        /// is decided by the sign of the sum of the latitudes, not by the direction of the arc.
        Float64 vertex_lat_rad = std::acos(std::fabs((first_is_lower ? cos_lat1 : cos_lat2) * std::sin(azimuth)));
        if (res.min_corner.y + res.max_corner.y < 0)
        {
            Float64 vertex_lat = -vertex_lat_rad * radians_to_degrees;
            if (res.min_corner.y > vertex_lat)
                res.min_corner.y = vertex_lat;
        }
        else
        {
            Float64 vertex_lat = vertex_lat_rad * radians_to_degrees;
            if (res.max_corner.y < vertex_lat)
                res.max_corner.y = vertex_lat;
        }
        return res;
    }

    /// Tells how `atan2(y, x)` compares with `half_pi` without calculating it: -1 if it is less, 1 if it is greater,
    /// 0 if it has to be calculated. For `y > 0` and `|x| > y / 2^20` the angle differs from pi / 2 by more than 4e-7,
    /// while the error of `atan2` is a few units in the last place (1e-15), and `half_pi` differs from pi / 2 by 6e-17.
    static int azimuthSide(Float64 y, Float64 x)
    {
        if (y > 0)
        {
            Float64 margin = y * 0x1p-20;
            if (x > margin)
                return -1;
            if (-x > margin)
                return 1;
        }
        return 0;
    }

    /// A range of longitudes, `left <= right`, inside [-180, 180].
    struct LongitudeInterval
    {
        Float64 left;
        Float64 right;
    };

    /// The start (the left end) or the end (the right end) of an interval.
    struct SweepEvent
    {
        LongitudeInterval interval;
        bool is_start;

        Float64 time() const { return is_start ? interval.left : interval.right; }
    };

    /// The order of the queue of the events, as a heap of the standard library wants it: whether `lhs` is after `rhs`.
    /// The events go by longitude; among longitudes that are equal within the tolerance a start is before an end.
    struct SweepEventIsAfter
    {
        bool operator()(const SweepEvent & lhs, const SweepEvent & rhs) const
        {
            Float64 lhs_time = lhs.time();
            Float64 rhs_time = rhs.time();
            if (!Math::equals(rhs_time, lhs_time))
                return rhs_time < lhs_time;
            return rhs.is_start && !lhs.is_start;
        }
    };

    /// The longest gap between the intervals (at most four): `gap_left` and `gap_right` are its ends,
    /// the result is `gap_right - gap_left`; zeros if the intervals leave no gap between the least and the greatest longitude.
    ///
    /// Boost.Geometry sweeps the ends of the intervals with `std::priority_queue`. Events whose longitudes are equal within
    /// the tolerance but not identical are equivalent for the queue, the order in which it returns them is determined by
    /// the heap algorithms of the standard library, and the ends of the gap, down to the last bit, depend on that order.
    /// So the same algorithms are called here in the same sequence, as `std::priority_queue` is specified to call them.
    static Float64 maximumGap(const LongitudeInterval * intervals, size_t count, Float64 & gap_left, Float64 & gap_right)
    {
        SweepEvent queue[4];
        size_t size = count;
        for (size_t i = 0; i < count; ++i)
            queue[i] = {intervals[i], true};

        SweepEventIsAfter is_after;
        std::make_heap(queue, queue + size, is_after);

        size_t overlap_count = 0;
        gap_left = 0;
        gap_right = 0;

        while (size != 0)
        {
            SweepEvent event = queue[0];
            std::pop_heap(queue, queue + size, is_after);
            --size;

            if (event.is_start)
            {
                ++overlap_count;
                queue[size] = {event.interval, false};
                ++size;
                std::push_heap(queue, queue + size, is_after);
            }
            else
            {
                --overlap_count;
                /// No interval is open: there is a gap up to the next start.
                if (overlap_count == 0 && size != 0)
                {
                    Float64 next_start = queue[0].interval.left;
                    Float64 gap = next_start - event.interval.right;
                    if (gap > gap_right - gap_left)
                    {
                        gap_left = event.interval.right;
                        gap_right = next_start;
                    }
                }
            }
        }

        return gap_right - gap_left;
    }
};

}


/** The comparable distance from a point and from a segment to an axis-aligned box: the value by which the search for
  * the nearest segment in a tree of boxes orders and prunes the boxes.
  *
  * The values reproduce `boost::geometry::comparable_distance(point, box)` and
  * `boost::geometry::comparable_distance(segment, box)` of Boost.Geometry bit for bit:
  * - in the Cartesian system the value is the squared distance;
  * - in the spherical system (the unit sphere, coordinates in degrees) the value is the haversine of the distance,
  *   `sin(distance / 2)^2`.
  *
  * In the spherical system the value is not always a lower bound of the distance to what the box contains, and it is
  * not always zero when the segment crosses the box: longitudes are compared as numbers, without bringing them to one
  * period; the position of the segment relative to the box is decided by comparisons of coordinates, as on the plane;
  * some intermediate boxes are built with exchanged corners. The search that uses the value returns what
  * Boost.Geometry returns only if every such value is reproduced exactly, so the code below follows the same sequence
  * of floating-point operations, including the conversions between degrees and radians that look redundant.
  */
namespace BoxDistance
{

/// `PointQuery<CS>(point).comparableDistanceToBox(box)`: the comparable distance from the point to the box.
template <typename CS>
struct PointQuery;

/// `SegmentQuery<CS>(p1, p2).comparableDistanceToBox(box)`: the comparable distance from the segment to the box.
/// The object keeps what depends only on the segment: one object is made for a segment and asked about many boxes.
template <typename CS>
struct SegmentQuery;


namespace Detail
{

/** The distance from a segment to a box, when the segment is not a single point, is found in the same way in both
  * coordinate systems: the position of the segment relative to the box is decided by comparisons of coordinates
  * (to the right or to the left of the box, below it, above it, or with overlapping ranges of both coordinates),
  * and then the distance is one of the elementary distances: from a corner of the box to the segment, from an endpoint
  * of the segment to a vertical edge of the box, or from an endpoint to a horizontal side of the box along the vertical.
  *
  * The functions below take `Ops`, which gives the coordinates and the elementary distances of a coordinate system:
  *   x(i), y(i)                            the coordinates of the endpoint `i` (0 or 1); the endpoints are in the order
  *                                         of points (by `x`, then by `y`, with a tolerance);
  *   boxX(ix), boxY(iy)                    the coordinates of the box: index 0 is the minimum, 1 is the maximum;
  *   cornerToSegment(ix, iy, first)        from the corner `(ix, iy)` of the box to the segment directed from the
  *                                         endpoint `first` to the other one;
  *   endpointToEdge(i, ix, iy_from, iy_to) from the endpoint `i` to the vertical edge `ix` of the box directed from
  *                                         `iy_from` to `iy_to`;
  *   vertical(i, iy)                       from the endpoint `i` to the horizontal line `iy` of the box along the vertical;
  *   segmentBelowBox()                     the whole distance when the segment is below the box;
  *   side(ix, iy)                          the side of the corner `(ix, iy)` relative to the segment from the endpoint 0 to 1.
  *
  * The directions of the segments and of the edges do not change the distances on paper, but they change the rounding,
  * so every call below passes them in the same direction as Boost.Geometry does.
  */

/// `a <= b` or `a >= b`. The algorithm is written for a segment that goes up from left to right;
/// the other segments are handled by the same code with the box reflected and the comparisons reversed.
inline bool compare(bool less_equal, Float64 a, Float64 b)
{
    return less_equal ? a <= b : a >= b;
}

/// The whole segment is to the right of the vertical edge `ix` of the box (or to the left of it, with the reversed
/// comparison and the edge taken from top to bottom); `near` is the endpoint on the side of the box.
template <typename Ops>
inline Float64 rightOfBox(Ops & ops, bool less_equal, int near, int ix, int iy_bottom, int iy_top)
{
    const int far = 1 - near;
    const Float64 near_y = ops.y(near);

    if (compare(less_equal, ops.boxY(iy_bottom), near_y))
    {
        if (compare(less_equal, near_y, ops.boxY(iy_top)))
        {
            if (Math::equals(ops.x(near), ops.x(far)))
            {
                const int high = ops.y(far) > near_y ? far : near;
                if (compare(less_equal, ops.y(high), ops.boxY(iy_top)))
                    return ops.endpointToEdge(high, ix, iy_bottom, iy_top);
                return ops.cornerToSegment(ix, iy_top, near);
            }
            return ops.endpointToEdge(near, ix, iy_bottom, iy_top);
        }
        return ops.cornerToSegment(ix, iy_top, near);
    }
    return ops.cornerToSegment(ix, iy_bottom, near);
}

/// The whole segment is above (or below) the horizontal side `iy` of the box: the distance from the endpoint `first`
/// along the vertical if the endpoint is over the box, and from the corner `(ix, iy)` to the segment otherwise.
template <typename Ops>
inline Float64 aboveOfBox(Ops & ops, bool less_equal, int first, int ix, int iy)
{
    if (compare(less_equal, ops.boxX(ix), ops.x(first)))
        return ops.vertical(first, iy);
    return ops.cornerToSegment(ix, iy, first);
}

/// `negative_slope`: the segment goes down from left to right.
template <typename Ops>
inline Float64 segmentToBox(Ops & ops, bool negative_slope)
{
    /// The segment is to the right or to the left of the box.
    if (ops.x(0) >= ops.boxX(1))
        return negative_slope ? rightOfBox(ops, false, 0, 1, 1, 0) : rightOfBox(ops, true, 0, 1, 0, 1);
    if (ops.x(1) <= ops.boxX(0))
        return negative_slope ? rightOfBox(ops, true, 1, 0, 0, 1) : rightOfBox(ops, false, 1, 0, 1, 0);

    /// The segment is below or above the box.
    const int upper = negative_slope ? 0 : 1;
    if (ops.y(upper) < ops.boxY(0))
        return ops.segmentBelowBox();
    if (ops.y(1 - upper) > ops.boxY(1))
    {
        if (negative_slope)
            return std::min(aboveOfBox(ops, false, 1, 1, 1), aboveOfBox(ops, false, 0, 0, 1));
        return std::min(aboveOfBox(ops, true, 0, 0, 1), aboveOfBox(ops, false, 1, 1, 1));
    }

    /// The line of the segment passes by the box if both corners of the diagonal that crosses the direction of
    /// the segment are on one side of it.
    const int sign = (ops.y(1) - ops.y(0)) < 0 ? -1 : 1;
    const int iy = negative_slope ? 0 : 1;
    if (ops.side(0, iy) * sign < 0)
        return ops.cornerToSegment(0, iy, 0);
    if (ops.side(1, 1 - iy) * sign > 0)
        return ops.cornerToSegment(1, 1 - iy, 0);

    /// Otherwise the segment is considered to cross the box.
    return 0;
}


/// The Cartesian system.

/// The squared distance from the point to the segment from `s1` to `s2`.
inline Float64 cartesianPointToSegment(const Point & p, const Point & s1, const Point & s2)
{
    const Float64 vx = s2.x - s1.x;
    const Float64 vy = s2.y - s1.y;
    const Float64 wx = p.x - s1.x;
    const Float64 wy = p.y - s1.y;

    Float64 closest_x;
    Float64 closest_y;

    const Float64 c1 = wx * vx + wy * vy;
    if (c1 <= 0)
    {
        closest_x = s1.x;
        closest_y = s1.y;
    }
    else
    {
        const Float64 c2 = vx * vx + vy * vy;
        if (c2 <= c1)
        {
            closest_x = s2.x;
            closest_y = s2.y;
        }
        else
        {
            const Float64 b = c1 / c2;
            closest_x = s1.x + vx * b;
            closest_y = s1.y + vy * b;
        }
    }

    const Float64 dx = p.x - closest_x;
    const Float64 dy = p.y - closest_y;
    return dy * dy + dx * dx;
}

inline Float64 cartesianPointToBox(const Point & p, const Box & box)
{
    Float64 result = 0;

    if (p.y < box.min_corner.y)
    {
        const Float64 diff = box.min_corner.y - p.y;
        result += diff * diff;
    }
    if (p.y > box.max_corner.y)
    {
        const Float64 diff = p.y - box.max_corner.y;
        result += diff * diff;
    }
    if (p.x < box.min_corner.x)
    {
        const Float64 diff = box.min_corner.x - p.x;
        result += diff * diff;
    }
    if (p.x > box.max_corner.x)
    {
        const Float64 diff = p.x - box.max_corner.x;
        result += diff * diff;
    }

    return result;
}

/// The order of points: by `x`, then by `y`; coordinates that are equal within the tolerance do not decide.
inline bool cartesianLess(const Point & left, const Point & right)
{
    if (!Math::equals(left.x, right.x))
        return left.x < right.x;
    if (!Math::equals(left.y, right.y))
        return left.y < right.y;
    return false;
}

struct CartesianOps
{
    Point endpoints[2];
    Float64 box_x[2];
    Float64 box_y[2];
    bool negative_slope;

    Float64 x(int i) const { return endpoints[i].x; }
    Float64 y(int i) const { return endpoints[i].y; }
    Float64 boxX(int ix) const { return box_x[ix]; }
    Float64 boxY(int iy) const { return box_y[iy]; }

    Float64 cornerToSegment(int ix, int iy, int first) const
    {
        return cartesianPointToSegment(Point(box_x[ix], box_y[iy]), endpoints[first], endpoints[1 - first]);
    }

    Float64 endpointToEdge(int i, int ix, int iy_from, int iy_to) const
    {
        return cartesianPointToSegment(endpoints[i], Point(box_x[ix], box_y[iy_from]), Point(box_x[ix], box_y[iy_to]));
    }

    Float64 vertical(int i, int iy) const
    {
        const Float64 diff = std::fabs(endpoints[i].y - box_y[iy]);
        return diff * diff;
    }

    Float64 segmentBelowBox() const
    {
        /// The same as for a segment above the box, from the upper endpoint: it is the last one for a segment of
        /// non-negative slope and the first one otherwise.
        return negative_slope ? aboveOfBox(*this, true, 0, 0, 0) : aboveOfBox(*this, false, 1, 1, 0);
    }

    int side(int ix, int iy) const
    {
        return Side<Cartesian>::apply(endpoints[0], endpoints[1], Point(box_x[ix], box_y[iy]));
    }
};


/// The spherical system.

/// The same numbers as `boost::geometry::math::pi`, `two_pi`, `half_pi`, `d2r` and `r2d`.
/// Degrees are converted to radians by a multiplication by `d2r`; radians are converted to degrees by a multiplication
/// by `r2d` in some places and by a division by `d2r` in others, and the two differ in the last bit.
inline constexpr Float64 pi = 3.141592653589793238462643383279502884;
inline constexpr Float64 two_pi = 2 * pi;
inline constexpr Float64 half_pi = pi / 2;
inline constexpr Float64 d2r = pi / 180.0;
inline constexpr Float64 r2d = 180.0 / pi;

/// A latitude in radians with its cosine and sine: every formula below needs them,
/// and one latitude takes part in many formulas of one calculation.
struct Latitude
{
    Float64 rad = 0;
    Float64 cos = 1;
    Float64 sin = 0;

    Latitude() = default;
    explicit Latitude(Float64 rad_) : rad(rad_), cos(std::cos(rad_)), sin(std::sin(rad_)) {}
};

struct SpherePoint
{
    /// Degrees.
    Float64 lon = 0;
    Float64 lat = 0;

    Float64 lon_rad = 0;
    Latitude latitude;

    SpherePoint() = default;
    SpherePoint(Float64 lon_, Float64 lat_) : lon(lon_), lat(lat_), lon_rad(lon_ * d2r), latitude(lat_ * d2r) {}
};

inline Float64 hav(Float64 theta)
{
    const Float64 sn = std::sin(0.5 * theta);
    return sn * sn;
}

/// The haversine of the distance between two points.
inline Float64 haversine(Float64 lon1, const Latitude & lat1, Float64 lon2, const Latitude & lat2)
{
    return hav(lat2.rad - lat1.rad) + lat1.cos * lat2.cos * hav(lon2 - lon1);
}

/// The haversine of a distance along a meridian.
inline Float64 meridian(Float64 distance)
{
    const Float64 s = std::sin(distance / 2.0);
    return s * s;
}

/// The azimuth of the great circle from the first point to the second one, at the first point.
inline Float64 azimuth(Float64 lon1, const Latitude & lat1, Float64 lon2, const Latitude & lat2)
{
    const Float64 dlon = lon2 - lon1;
    const Float64 cos_dlon = std::cos(dlon);
    const Float64 sin_dlon = std::sin(dlon);

    const Float64 y = sin_dlon * lat2.cos;
    const Float64 x = lat1.cos * lat2.sin - lat1.sin * lat2.cos * cos_dlon;
    return std::atan2(y, x);
}

/// The azimuths of the same great circle at the first point and at the second point.
inline void azimuths(Float64 lon1, const Latitude & lat1, Float64 lon2, const Latitude & lat2, Float64 & forward, Float64 & reverse)
{
    const Float64 dlon = lon2 - lon1;
    const Float64 cos_dlon = std::cos(dlon);
    const Float64 sin_dlon = std::sin(dlon);

    {
        const Float64 y = sin_dlon * lat2.cos;
        const Float64 x = lat1.cos * lat2.sin - lat1.sin * lat2.cos * cos_dlon;
        forward = std::atan2(y, x);
    }
    {
        const Float64 y = sin_dlon * lat1.cos;
        const Float64 x = lat2.sin * lat1.cos * cos_dlon - lat2.cos * lat1.sin;
        reverse = std::atan2(y, x);
    }
}

/// The haversine of the distance from a point to a great circle, from the haversine of the distance `d1` to a point of
/// the circle and the angle `d_crs1` at that point between the circle and the direction to the point.
inline Float64 crossTrack(Float64 d_crs1, Float64 d1)
{
    const Float64 sin_d_crs1 = std::sin(d_crs1);
    const Float64 d1_x_sin = d1 * sin_d_crs1;
    const Float64 d = d1_x_sin * (sin_d_crs1 - d1_x_sin);
    return d / (0.5 + std::sqrt(0.25 - d));
}

/** The haversine of the distance from the point `(p_lon, p_lat)` to the arc of the meridian `lon` between the latitudes
  * `a` and `b` (to a vertical edge of a box), with the arc directed from `a` to `b`.
  *
  * It is the general distance from a point to an arc of a great circle (as in `cornerToSegment` for a segment),
  * where the difference of the longitudes of the ends of the arc is zero, and the differences of the longitudes
  * of the point and of both ends are the same number. An arc shorter than about 3e-8 radians (the haversine of its
  * length is zero within the tolerance) is taken as its first end.
  */
inline Float64 pointToMeridianArc(Float64 p_lon, const Latitude & p_lat, Float64 lon, const Latitude & a, const Latitude & b)
{
    /// The sine and the cosine of the zero difference of the longitudes of the ends of the arc.
    constexpr Float64 sin_zero = 0.0;
    constexpr Float64 cos_zero = 1.0;

    const Float64 hav_dlon = hav(p_lon - lon);

    const Float64 d1 = hav(p_lat.rad - a.rad) + a.cos * p_lat.cos * hav_dlon;
    const Float64 d3 = hav(b.rad - a.rad) + a.cos * b.cos * (sin_zero * sin_zero);
    if (Math::equals(d3, 0.0))
        return d1;
    const Float64 d2 = hav(p_lat.rad - b.rad) + b.cos * p_lat.cos * hav_dlon;

    const Float64 dlon = p_lon - lon;
    const Float64 cos_dlon = std::cos(dlon);
    const Float64 sin_dlon = std::sin(dlon);
    const Float64 y = sin_dlon * p_lat.cos;

    /// The point projects onto the arc if it is ahead of the first end and behind the second one.
    const Float64 crs_ad = std::atan2(y, a.cos * p_lat.sin - a.sin * p_lat.cos * cos_dlon);
    const Float64 crs_ab = std::atan2(sin_zero * b.cos, a.cos * b.sin - a.sin * b.cos * cos_zero);
    const Float64 d_crs1 = crs_ad - crs_ab;
    const Float64 projection1 = std::cos(d_crs1) * d1 / d3;
    if (!(projection1 > 0.0))
        return std::min(d1, d2);

    const Float64 crs_bd = std::atan2(y, b.cos * p_lat.sin - b.sin * p_lat.cos * cos_dlon);
    const Float64 crs_ba = std::atan2(sin_zero * a.cos, b.sin * a.cos * cos_zero - b.cos * a.sin) - pi;
    const Float64 d_crs2 = crs_bd - crs_ba;
    const Float64 projection2 = std::cos(d_crs2) * d2 / d3;
    if (!(projection2 > 0.0))
        return std::min(d1, d2);

    return crossTrack(d_crs1, d1);
}

/// The point (in radians) and the box are taken as they are: longitudes are not brought to one period.
/// `known_latitude` is the latitude of the point with its cosine and sine, if they are known already.
inline Float64 sphericalPointToBox(Float64 plon, Float64 plat, const Latitude * known_latitude, const Box & box)
{
    const Float64 lon_min = box.min_corner.x * d2r;
    const Float64 lat_min = box.min_corner.y * d2r;
    const Float64 lon_max = box.max_corner.x * d2r;
    const Float64 lat_max = box.max_corner.y * d2r;

    /// The point is in the band of longitudes of the box, maybe after a shift by a period.
    if ((plon >= lon_min && plon <= lon_max) || plon + two_pi <= lon_max)
    {
        if (plat > lat_max)
            return meridian(plat - lat_max);
        if (plat < lat_min)
            return meridian(lat_min - plat);
        return 0;
    }

    /// Otherwise the nearest of the two vertical edges is chosen by the meridian midway between them outside the box.
    bool use_left_edge;
    if (lon_max > pi)
    {
        const Float64 lon_midway = (lon_min - lon_max) / 2.0 + pi;
        use_left_edge = plon > lon_midway;
    }
    else
    {
        const Float64 lon_sum = lon_min + lon_max;
        if (Math::equals(lon_sum, 0.0))
        {
            use_left_edge = plon < lon_min;
        }
        else
        {
            Float64 lon_midway = lon_sum / 2.0 - pi;
            if (lon_midway > pi)
                lon_midway -= two_pi;
            else if (lon_midway < -pi)
                lon_midway += two_pi;

            use_left_edge = lon_sum > 0 ? (plon < lon_min && plon >= lon_midway) : (plon <= lon_max || plon > lon_midway);
        }
    }

    return pointToMeridianArc(
        plon, known_latitude ? *known_latitude : Latitude(plat), use_left_edge ? lon_min : lon_max, Latitude(lat_min), Latitude(lat_max));
}

/// Brings a longitude in degrees to (-180, 180]. Longitudes within the tolerance of the antimeridian become 180.
inline void normalizeLongitude(Float64 & lon)
{
    if (Math::equals(std::fabs(lon), 180.0))
    {
        lon = 180.0;
    }
    else if (lon > 180.0)
    {
        lon = std::fmod(lon + 180.0, 360.0) - 180.0;
        if (Math::equals(lon, -180.0))
            lon = 180.0;
    }
    else if (lon < -180.0)
    {
        lon = std::fmod(lon - 180.0, 360.0) + 180.0;
    }
}

/// The same with the looser tolerance that the comparison of points for equality uses.
inline void normalizeLongitudeLoosely(Float64 & lon)
{
    constexpr Float64 epsilon = static_cast<Float64>(std::numeric_limits<Float32>::epsilon());

    if (std::fabs(std::fabs(lon) - 180.0) <= epsilon)
    {
        lon = 180.0;
    }
    else if (lon > 180.0)
    {
        lon = std::fmod(lon + 180.0, 360.0) - 180.0;
        if (std::fabs(lon + 180.0) <= epsilon)
            lon = 180.0;
    }
    else if (lon < -180.0)
    {
        lon = std::fmod(lon - 180.0, 360.0) + 180.0;
    }
}

inline bool isPole(Float64 lat)
{
    return Math::equals(std::fabs(lat), 90.0);
}

/// The points coincide: after the normalization (a pole has the longitude 0) the coordinates are equal within the tolerance.
inline bool sphericalEquals(const Point & a, const Point & b)
{
    Float64 lon_a = a.x;
    normalizeLongitudeLoosely(lon_a);
    if (isPole(a.y))
        lon_a = 0;

    Float64 lon_b = b.x;
    normalizeLongitudeLoosely(lon_b);
    if (isPole(b.y))
        lon_b = 0;

    return Math::equals(lon_a, lon_b) && Math::equals(a.y, b.y);
}

/// The order of points: by longitude, then by latitude, where all points of the antimeridian have the largest longitude,
/// and points of one meridian, of the antimeridian or at one pole are ordered by latitude only.
inline bool sphericalLess(Float64 left_lon, Float64 left_lat, Float64 right_lon, Float64 right_lat)
{
    bool left_at_antimeridian = false;
    bool right_at_antimeridian = false;

    bool by_latitude = Math::equals(left_lon, right_lon);
    if (!by_latitude)
    {
        left_at_antimeridian = Math::equals(std::fabs(left_lon), 180.0);
        right_at_antimeridian = Math::equals(std::fabs(right_lon), 180.0);
        by_latitude = (left_at_antimeridian && right_at_antimeridian) || (Math::equals(left_lat, right_lat) && isPole(left_lat));
    }

    if (by_latitude)
        return !Math::equals(left_lat, right_lat) && left_lat < right_lat;
    if (left_at_antimeridian)
        return false;
    if (right_at_antimeridian)
        return true;
    return left_lon < right_lon;
}

/// The difference of two longitudes in degrees within [0, 360).
inline Float64 longitudeDistanceUnsigned(Float64 from, Float64 to)
{
    Float64 diff = to - from;
    normalizeLongitude(diff);
    if (diff < 0)
        diff += 360.0;
    return diff;
}

/// The point is inside or on the border of the box; all in degrees. The box may have the minimum longitude larger than
/// the maximum one (see `segmentBelowBox`): it covers nothing then.
inline bool boxCoversPoint(Float64 lon, Float64 lat, Float64 lon_min, Float64 lat_min, Float64 lon_max, Float64 lat_max)
{
    if (!(lat >= lat_min && lat <= lat_max))
        return false;

    if (lon >= lon_min && lon <= lon_max)
        return true;
    if (lon_max - lon_min >= 360.0)
        return true;
    return lon_min + longitudeDistanceUnsigned(lon_min, lon) <= lon_max;
}

/// The boxes have no common points; all in degrees.
inline bool boxesDisjoint(
    Float64 lon_min1, Float64 lat_min1, Float64 lon_max1, Float64 lat_max1,
    Float64 lon_min2, Float64 lat_min2, Float64 lon_max2, Float64 lat_max2)
{
    const Float64 diff1 = lon_max1 - lon_min1;
    const Float64 diff2 = lon_max2 - lon_min2;

    if (diff1 < 360.0 && diff2 < 360.0)
    {
        /// The second box translated to the right of the minimum longitude of the first one.
        const Float64 lon_min2_translated = lon_min1 + longitudeDistanceUnsigned(lon_min1, lon_min2);
        Float64 lon_max2_translated = lon_min2_translated - 360.0 + diff2;
        if (std::fabs(lon_max2_translated - lon_max2) < 180.0)
            lon_max2_translated = lon_max2;

        if (lon_min2_translated > lon_max1 && lon_max2_translated < lon_min1)
            return true;
    }

    if (lat_max1 < lat_min2)
        return true;
    if (lat_min1 > lat_max2)
        return true;
    return false;
}

/** The box of an arc of a great circle: the longitudes of the ends (the second one is increased by a period if the arc
  * crosses the antimeridian) and the range of latitudes, which is wider than the latitudes of the ends if the arc
  * passes through the point of the great circle that is the nearest to a pole (the vertex).
  * The coordinates on input and on output are in degrees or in radians: Boost.Geometry calculates the box in both ways
  * in different places, with different rounding.
  */
template <bool degrees>
inline void arcEnvelope(
    Float64 lon1, Float64 lat1, Latitude latitude1,
    Float64 lon2, Float64 lat2, Latitude latitude2,
    Float64 & lon_min, Float64 & lat_min, Float64 & lon_max, Float64 & lat_max)
{
    constexpr Float64 max_latitude = degrees ? 90.0 : half_pi;
    constexpr Float64 half_period = degrees ? 180.0 : pi;
    constexpr Float64 period = degrees ? 360.0 : two_pi;

    /// A pole has no longitude of its own: an arc to a pole lies on a meridian.
    const bool is_pole1 = Math::equals(std::fabs(lat1), max_latitude);
    const bool is_pole2 = Math::equals(std::fabs(lat2), max_latitude);
    if (is_pole1 && is_pole2)
    {
        lon1 = 0;
        lon2 = 0;
    }
    else if (is_pole1)
    {
        lon1 = lon2;
    }
    else if (is_pole2)
    {
        lon2 = lon1;
    }

    if (lon1 == lon2)
    {
        if (lat1 > lat2)
        {
            std::swap(lat1, lat2);
            std::swap(latitude1, latitude2);
        }
    }
    else
    {
        if (lon1 > lon2)
        {
            std::swap(lon1, lon2);
            std::swap(lat1, lat2);
            std::swap(latitude1, latitude2);
        }

        if (std::fabs(lon1 - lon2) > half_period)
        {
            lon1 += period;
            std::swap(lon1, lon2);
            std::swap(lat1, lat2);
            std::swap(latitude1, latitude2);
        }
    }

    Float64 a1;
    Float64 a2;
    azimuths(degrees ? lon1 * d2r : lon1, latitude1, degrees ? lon2 * d2r : lon2, latitude2, a1, a2);

    if (lat1 > lat2)
    {
        std::swap(lat1, lat2);
        std::swap(latitude1, latitude2);
        std::swap(a1, a2);
    }

    /// The azimuth passes through east or west between the ends: the vertex is inside the arc.
    const bool contains_vertex = a1 < a2 ? (a1 < half_pi && half_pi < a2) : (a1 > half_pi && half_pi > a2);
    if (contains_vertex)
    {
        const Float64 vertex_lat_rad = std::acos(std::fabs(latitude1.cos * std::sin(a1)));

        if (lat1 + lat2 < 0)
        {
            const Float64 vertex_lat = degrees ? -vertex_lat_rad * r2d : -vertex_lat_rad;
            if (lat1 > vertex_lat)
                lat1 = vertex_lat;
        }
        else
        {
            const Float64 vertex_lat = degrees ? vertex_lat_rad * r2d : vertex_lat_rad;
            if (lat2 < vertex_lat)
                lat2 = vertex_lat;
        }
    }

    lon_min = lon1;
    lat_min = lat1;
    lon_max = lon2;
    lat_max = lat2;
}

/// The longitude of the vertex of the great circle through two points, given the latitude of the vertex; in radians.
/// For an arc of a meridian the result is a latitude instead of a longitude, as in Boost.Geometry.
inline Float64 vertexLongitude(Float64 lon1, const Latitude & lat1, Float64 lon2, const Latitude & lat2, Float64 vertex_lat)
{
    if (Math::equals(vertex_lat, lat1.rad))
        return lon1;
    if (Math::equals(vertex_lat, lat2.rad))
        return lon2;
    if (Math::equals(lon1, lon2))
        return std::max(lat1.rad, lat2.rad);

    const Float64 sin_l12 = std::sin(lon1 - lon2);
    const Float64 cos_l12 = std::cos(lon1 - lon2);
    const Float64 cos_vertex_lat = std::cos(vertex_lat);

    const Float64 a = lat1.sin * lat2.cos * cos_vertex_lat * sin_l12;
    const Float64 b = lat1.sin * lat2.cos * cos_vertex_lat * cos_l12 - lat1.cos * lat2.sin * cos_vertex_lat;
    const Float64 dlon = std::atan2(b, a) + pi;

    Float64 vertex_lon = std::fmod(lon1 + dlon, 2 * pi);
    if (vertex_lat < 0)
        vertex_lon -= pi;
    if (std::fabs(lon1 - lon2) > pi)
        vertex_lon -= pi;
    return vertex_lon;
}

/// 1, -1 or 0: on which side of the direction `azimuth` the direction `other` is (0 also for the opposite direction).
inline int azimuthSide(Float64 azimuth, Float64 other)
{
    Float64 diff = azimuth - other;
    while (diff > pi)
        diff -= two_pi;
    while (diff <= -pi)
        diff += two_pi;

    if (Math::equals(diff, 0.0) || Math::equals(diff, pi) || Math::equals(diff, -pi))
        return 0;
    return diff > 0 ? -1 : 1;
}

/// The box in the form the algorithm for a segment uses it: reflected about the equator together with the segment,
/// if the segment is closer to the south pole than to the north pole.
struct SphereBox
{
    /// Degrees. Index 0 is the minimum, 1 is the maximum.
    Float64 lon[2];
    Float64 lat[2];

    Float64 lon_rad[2];
    Float64 lat_rad[2];

    Latitude latitudes[2];
    bool has_latitude[2] = {false, false};

    SphereBox(const Box & box, bool mirrored)
    {
        lon[0] = box.min_corner.x;
        lon[1] = box.max_corner.x;
        lat[0] = mirrored ? -box.max_corner.y : box.min_corner.y;
        lat[1] = mirrored ? -box.min_corner.y : box.max_corner.y;

        lon_rad[0] = lon[0] * d2r;
        lon_rad[1] = lon[1] * d2r;
        lat_rad[0] = lat[0] * d2r;
        lat_rad[1] = lat[1] * d2r;
    }

    const Latitude & latitude(int iy)
    {
        if (!has_latitude[iy])
        {
            latitudes[iy] = Latitude(lat_rad[iy]);
            has_latitude[iy] = true;
        }
        return latitudes[iy];
    }
};

}


template <>
struct PointQuery<Cartesian>
{
    explicit PointQuery(const Point & point_) : point(point_) {}

    Float64 comparableDistanceToBox(const Box & box) const
    {
        return Detail::cartesianPointToBox(point, box);
    }

private:
    Point point;
};

template <>
struct PointQuery<Spherical>
{
    explicit PointQuery(const Point & point_) : point(point_.x, point_.y) {}

    Float64 comparableDistanceToBox(const Box & box) const
    {
        return Detail::sphericalPointToBox(point.lon_rad, point.latitude.rad, &point.latitude, box);
    }

private:
    /// The radians and the cosine and the sine of the latitude are calculated once.
    Detail::SpherePoint point;
};


template <>
struct SegmentQuery<Cartesian>
{
    SegmentQuery(const Point & p1, const Point & p2)
        : first(p1)
        , degenerate(Math::equals(p1.x, p2.x) && Math::equals(p1.y, p2.y))
    {
        const bool in_order = Detail::cartesianLess(p1, p2);
        endpoints[0] = in_order ? p1 : p2;
        endpoints[1] = in_order ? p2 : p1;
        negative_slope = endpoints[0].x < endpoints[1].x && endpoints[0].y > endpoints[1].y;
    }

    Float64 comparableDistanceToBox(const Box & box) const
    {
        /// A segment whose ends coincide within the tolerance is its first point.
        if (degenerate)
            return Detail::cartesianPointToBox(first, box);

        Detail::CartesianOps ops{
            {endpoints[0], endpoints[1]}, {box.min_corner.x, box.max_corner.x}, {box.min_corner.y, box.max_corner.y}, negative_slope};
        return Detail::segmentToBox(ops, negative_slope);
    }

private:
    Point first;
    /// In the order of points.
    Point endpoints[2];
    bool degenerate;
    bool negative_slope;
};


/** What is calculated once for a segment and used for every box:
  * - whether the ends coincide, whether the segment is reflected about the equator, the order of the ends,
  *   their radians, the cosines and the sines of their latitudes;
  * and, when a box needs them for the first time:
  * - for each direction of the segment, the haversine of its length and its azimuths at both ends
  *   (the distance from a corner of a box to the segment);
  * - the normal of the plane of the great circle (the side of a corner of a box);
  * - for a segment that is below a box: the ends with normalized longitudes, the box of the arc, its azimuth,
  *   and the vertex of the great circle calculated in the two ways that Boost.Geometry uses.
  * So `comparableDistanceToBox` is not `const`, and one object must not be used from several threads.
  */
template <>
struct SegmentQuery<Spherical>
{
    SegmentQuery(const Point & p1, const Point & p2)
        : degenerate(Detail::sphericalEquals(p1, p2))
    {
        if (degenerate)
        {
            first = Detail::SpherePoint(p1.x, p1.y);
            return;
        }

        /// The vertex of the great circle must be its northernmost point: otherwise everything is reflected about the equator.
        mirrored = p1.y + p2.y < 0;
        const Float64 lat1 = mirrored ? -p1.y : p1.y;
        const Float64 lat2 = mirrored ? -p2.y : p2.y;

        const bool in_order = Detail::sphericalLess(p1.x, lat1, p2.x, lat2);
        endpoints[0] = in_order ? Detail::SpherePoint(p1.x, lat1) : Detail::SpherePoint(p2.x, lat2);
        endpoints[1] = in_order ? Detail::SpherePoint(p2.x, lat2) : Detail::SpherePoint(p1.x, lat1);
        negative_slope = endpoints[0].lon < endpoints[1].lon && endpoints[0].lat > endpoints[1].lat;
    }

    Float64 comparableDistanceToBox(const Box & box)
    {
        /// A segment whose ends coincide within the tolerance is its first point.
        if (degenerate)
            return Detail::sphericalPointToBox(first.lon_rad, first.latitude.rad, &first.latitude, box);

        Ops ops{*this, Detail::SphereBox(box, mirrored)};
        return Detail::segmentToBox(ops, negative_slope);
    }

private:
    /// The part of the distance from a point to the segment that depends only on the segment.
    struct Track
    {
        bool ready = false;
        /// The haversine of the length is zero within the tolerance: the distance is measured to the first end.
        bool zero_length = false;
        Float64 length = 0;
        /// The azimuth at the first end to the second one, and at the second end to the first one.
        Float64 crs_ab = 0;
        Float64 crs_ba = 0;
    };

    struct Normal
    {
        bool ready = false;
        Float64 x = 0;
        Float64 y = 0;
        Float64 z = 0;
    };

    struct Below
    {
        bool ready = false;

        /// The ends with normalized longitudes, in radians, ordered by longitude.
        Float64 lon1 = 0;
        Float64 lon2 = 0;
        Detail::Latitude lat1;
        Detail::Latitude lat2;
        /// The box of the arc, in degrees.
        Float64 envelope_lon_min = 0;
        Float64 envelope_lat_min = 0;
        Float64 envelope_lon_max = 0;
        Float64 envelope_lat_max = 0;
        /// The azimuth from the first of these ends to the second one.
        Float64 azimuth = 0;
        /// The vertex of the great circle is its northernmost point (or the southernmost one).
        bool vertex_north = false;

        /// The vertex of the arc (its point with the extreme latitude) calculated in two ways: from the ends with
        /// normalized longitudes and the box of the arc in radians (`near`: only when the check for the crossing needs it),
        /// and from the ends as they are and the box of the arc in degrees (`far`).
        /// The longitude is in degrees and in radians after the conversion to degrees and back, the latitude is in radians
        /// after the same conversions: the final comparisons use these forms.
        bool near_ready = false;
        Float64 near_lon_before = 0;
        Float64 near_lat_before = 0;
        Float64 near_lon = 0;
        Float64 near_lon_rad = 0;
        Float64 near_lat_rad = 0;

        Float64 far_lon = 0;
        Float64 far_lon_rad = 0;
        Float64 far_lat_rad = 0;
    };

    const Track & track(int first_index)
    {
        Track & res = tracks[first_index];
        if (!res.ready)
        {
            const Detail::SpherePoint & a = endpoints[first_index];
            const Detail::SpherePoint & b = endpoints[1 - first_index];

            res.length = Detail::haversine(a.lon_rad, a.latitude, b.lon_rad, b.latitude);
            res.zero_length = Math::equals(res.length, 0.0);
            if (!res.zero_length)
            {
                Float64 reverse;
                Detail::azimuths(a.lon_rad, a.latitude, b.lon_rad, b.latitude, res.crs_ab, reverse);
                res.crs_ba = reverse - Detail::pi;
            }
            res.ready = true;
        }
        return res;
    }

    const Normal & getNormal()
    {
        if (!normal.ready)
        {
            const Detail::SpherePoint & a = endpoints[0];
            const Detail::SpherePoint & b = endpoints[1];

            const Float64 c1x = a.latitude.cos * std::cos(a.lon_rad);
            const Float64 c1y = a.latitude.cos * std::sin(a.lon_rad);
            const Float64 c1z = a.latitude.sin;

            const Float64 c2x = b.latitude.cos * std::cos(b.lon_rad);
            const Float64 c2y = b.latitude.cos * std::sin(b.lon_rad);
            const Float64 c2z = b.latitude.sin;

            normal.x = c1y * c2z - c1z * c2y;
            normal.y = c1z * c2x - c1x * c2z;
            normal.z = c1x * c2y - c1y * c2x;
            normal.ready = true;
        }
        return normal;
    }

    /// The ends in the order in which the algorithm for a segment below a box takes them.
    const Detail::SpherePoint & belowFirst() const { return endpoints[negative_slope ? 1 : 0]; }
    const Detail::SpherePoint & belowSecond() const { return endpoints[negative_slope ? 0 : 1]; }

    const Below & getBelow()
    {
        if (!below.ready)
        {
            const Detail::SpherePoint & q1 = belowFirst();
            const Detail::SpherePoint & q2 = belowSecond();

            Float64 normalized_lon1 = q1.lon;
            Detail::normalizeLongitude(normalized_lon1);
            if (Detail::isPole(q1.lat))
                normalized_lon1 = 0;

            Float64 normalized_lon2 = q2.lon;
            Detail::normalizeLongitude(normalized_lon2);
            if (Detail::isPole(q2.lat))
                normalized_lon2 = 0;

            /// For the check whether the arc crosses the box.
            {
                below.lon1 = normalized_lon1 * Detail::d2r;
                below.lat1 = q1.latitude;
                below.lon2 = normalized_lon2 * Detail::d2r;
                below.lat2 = q2.latitude;
                if (below.lon1 > below.lon2)
                {
                    std::swap(below.lon1, below.lon2);
                    std::swap(below.lat1, below.lat2);
                }

                Float64 lon_min;
                Float64 lat_min;
                Float64 lon_max;
                Float64 lat_max;
                Detail::arcEnvelope<false>(
                    below.lon1, below.lat1.rad, below.lat1, below.lon2, below.lat2.rad, below.lat2, lon_min, lat_min, lon_max, lat_max);
                below.envelope_lon_min = lon_min / Detail::d2r;
                below.envelope_lat_min = lat_min / Detail::d2r;
                below.envelope_lon_max = lon_max / Detail::d2r;
                below.envelope_lat_max = lat_max / Detail::d2r;

                below.azimuth = Detail::azimuth(below.lon1, below.lat1, below.lon2, below.lat2);
                below.vertex_north = below.lat1.rad + below.lat2.rad > 0;
            }

            /// The vertex for a box that the check rejects early.
            {
                Float64 lon_min;
                Float64 lat_min;
                Float64 lon_max;
                Float64 lat_max;
                Detail::arcEnvelope<true>(
                    normalized_lon1, q1.lat, q1.latitude, normalized_lon2, q2.lat, q2.latitude, lon_min, lat_min, lon_max, lat_max);

                Float64 lon1 = q1.lon_rad;
                Float64 lon2 = q2.lon_rad;
                Detail::Latitude lat1 = q1.latitude;
                Detail::Latitude lat2 = q2.latitude;
                if (lon1 > lon2)
                {
                    std::swap(lon1, lon2);
                    std::swap(lat1, lat2);
                }

                const Float64 vertex_lat = (lat1.rad + lat2.rad > 0 ? lat_max : lat_min) * Detail::d2r;
                const Float64 vertex_lon = Detail::vertexLongitude(lon1, lat1, lon2, lat2, vertex_lat);

                below.far_lon = vertex_lon * Detail::r2d;
                below.far_lon_rad = below.far_lon * Detail::d2r;
                below.far_lat_rad = vertex_lat * Detail::r2d * Detail::d2r;
            }

            below.ready = true;
        }
        return below;
    }

    void prepareNearVertex()
    {
        if (below.near_ready)
            return;

        below.near_lat_before = (below.vertex_north ? below.envelope_lat_max : below.envelope_lat_min) * Detail::d2r;
        below.near_lon_before = Detail::vertexLongitude(below.lon1, below.lat1, below.lon2, below.lat2, below.near_lat_before);

        below.near_lon = below.near_lon_before * Detail::r2d;
        below.near_lon_rad = below.near_lon * Detail::d2r;
        below.near_lat_rad = below.near_lat_before * Detail::r2d * Detail::d2r;
        below.near_ready = true;
    }

    struct Ops
    {
        SegmentQuery & query;
        Detail::SphereBox box;

        Float64 x(int i) const { return query.endpoints[i].lon; }
        Float64 y(int i) const { return query.endpoints[i].lat; }
        Float64 boxX(int ix) const { return box.lon[ix]; }
        Float64 boxY(int iy) const { return box.lat[iy]; }

        Float64 cornerToSegment(int ix, int iy, int first_index)
        {
            const Track & track = query.track(first_index);
            const Detail::SpherePoint & a = query.endpoints[first_index];
            const Detail::SpherePoint & b = query.endpoints[1 - first_index];
            const Float64 lon = box.lon_rad[ix];
            const Detail::Latitude & lat = box.latitude(iy);

            const Float64 d1 = Detail::haversine(a.lon_rad, a.latitude, lon, lat);
            if (track.zero_length)
                return d1;
            const Float64 d2 = Detail::haversine(b.lon_rad, b.latitude, lon, lat);

            /// The corner projects onto the arc if it is ahead of the first end and behind the second one.
            const Float64 d_crs1 = Detail::azimuth(a.lon_rad, a.latitude, lon, lat) - track.crs_ab;
            const Float64 projection1 = std::cos(d_crs1) * d1 / track.length;
            if (!(projection1 > 0.0))
                return std::min(d1, d2);

            const Float64 d_crs2 = Detail::azimuth(b.lon_rad, b.latitude, lon, lat) - track.crs_ba;
            const Float64 projection2 = std::cos(d_crs2) * d2 / track.length;
            if (!(projection2 > 0.0))
                return std::min(d1, d2);

            return Detail::crossTrack(d_crs1, d1);
        }

        Float64 endpointToEdge(int i, int ix, int iy_from, int iy_to)
        {
            const Detail::SpherePoint & p = query.endpoints[i];
            const Detail::Latitude & from = box.latitude(iy_from);
            const Detail::Latitude & to = box.latitude(iy_to);
            return Detail::pointToMeridianArc(p.lon_rad, p.latitude, box.lon_rad[ix], from, to);
        }

        Float64 vertical(int i, int iy) const
        {
            return Detail::meridian(std::fabs(query.endpoints[i].latitude.rad - box.lat_rad[iy]));
        }

        int side(int ix, int iy)
        {
            const Normal & n = query.getNormal();
            const Detail::Latitude & lat = box.latitude(iy);
            const Float64 lon = box.lon_rad[ix];

            const Float64 dist = n.x * lat.cos * std::cos(lon) + n.y * lat.cos * std::sin(lon) + n.z * lat.sin;
            return Math::equals(dist, 0.0) ? 0 : (dist > 0 ? 1 : -1);
        }

        /** The segment is to the south of the box (after the reflection its great circle bends to the north, to the box),
          * and their ranges of longitudes overlap. If the arc is found to cross the box, the distance is zero.
          * Otherwise the arc is the nearest to the box at its vertex or at an end: the distance is measured along
          * the meridian of the vertex to the lower side of the box if the vertex is in the range of longitudes of the box,
          * and from a lower corner of the box to the arc otherwise.
          *
          * As in Boost.Geometry, for a segment of negative slope the check for the crossing gets the box with exchanged
          * longitudes: it is skipped unless the arc reaches beyond the eastern side of the box, and it never finds
          * a crossing by the vertex. And the distance along the meridian is the absolute difference of the latitudes,
          * also when the vertex is above the lower side of the box, that is, inside the box.
          */
        Float64 segmentBelowBox()
        {
            const bool negative = query.negative_slope;
            const Below & arc = query.getBelow();

            /// For a segment of negative slope the box is taken with the left and the right sides exchanged,
            /// so its minimum longitude is larger than the maximum one.
            const int ix_min = negative ? 1 : 0;
            const int ix_max = 1 - ix_min;

            /// The box is converted to radians and back to degrees.
            const Float64 lon_min = box.lon_rad[ix_min] * Detail::r2d;
            const Float64 lat_min = box.lat_rad[0] * Detail::r2d;
            const Float64 lon_max = box.lon_rad[ix_max] * Detail::r2d;
            const Float64 lat_max = box.lat_rad[1] * Detail::r2d;

            const Detail::SpherePoint & q1 = query.belowFirst();
            const Detail::SpherePoint & q2 = query.belowSecond();
            if (Detail::boxCoversPoint(q1.lon, q1.lat, lon_min, lat_min, lon_max, lat_max)
                || Detail::boxCoversPoint(q2.lon, q2.lat, lon_min, lat_min, lon_max, lat_max))
                return 0;

            bool near_vertex = false;
            if (!Detail::boxesDisjoint(
                    lon_min, lat_min, lon_max, lat_max,
                    arc.envelope_lon_min, arc.envelope_lat_min, arc.envelope_lon_max, arc.envelope_lat_max))
            {
                /// And to radians again.
                const Float64 lon_rad[2] = {lon_min * Detail::d2r, lon_max * Detail::d2r};
                const Float64 lat_min_rad = lat_min * Detail::d2r;
                const Float64 lat_max_rad = lat_max * Detail::d2r;

                /// Usually the round trip gives the same number, whose cosine and sine may be known already.
                const Detail::Latitude lat_trig[2] = {
                    lat_min_rad == box.lat_rad[0] ? box.latitude(0) : Detail::Latitude(lat_min_rad),
                    lat_max_rad == box.lat_rad[1] ? box.latitude(1) : Detail::Latitude(lat_max_rad)};

                /// The arc crosses the box unless all four corners of the box are on one side of the great circle:
                /// the sides are found by the azimuths from the first end of the arc to the corners.
                Float64 cos_dlon[2];
                Float64 sin_dlon[2];
                int first_side = 0;
                for (int corner = 0; corner < 4; ++corner)
                {
                    const int ix = corner & 1;
                    const int iy = corner >> 1;
                    if (corner < 2)
                    {
                        const Float64 dlon = lon_rad[ix] - arc.lon1;
                        cos_dlon[ix] = std::cos(dlon);
                        sin_dlon[ix] = std::sin(dlon);
                    }

                    const Detail::Latitude & lat = lat_trig[iy];
                    const Float64 corner_azimuth = std::atan2(
                        sin_dlon[ix] * lat.cos, arc.lat1.cos * lat.sin - arc.lat1.sin * lat.cos * cos_dlon[ix]);
                    const int corner_side = Detail::azimuthSide(arc.azimuth, corner_azimuth);

                    if (corner == 0)
                        first_side = corner_side;
                    if (corner_side == 0 || corner_side != first_side)
                        return 0;
                }

                /// The box is on the side of the pole to which the great circle bends, but it can be above the vertex.
                const bool all_positive = first_side > 0;
                if (all_positive != arc.vertex_north
                    && (arc.vertex_north ? arc.lat1.rad < lat_min_rad : arc.lat1.rad > lat_max_rad))
                {
                    query.prepareNearVertex();
                    const Float64 lat_below = arc.vertex_north ? lat_min_rad : lat_max_rad;
                    if (arc.near_lon_before >= lon_rad[0] && arc.near_lon_before <= lon_rad[1]
                        && std::fabs(arc.near_lat_before) > std::fabs(lat_below))
                        return 0;
                    near_vertex = true;
                }
            }

            const Float64 vertex_lon = near_vertex ? arc.near_lon : arc.far_lon;
            const Float64 vertex_lon_rad = near_vertex ? arc.near_lon_rad : arc.far_lon_rad;
            const Float64 vertex_lat_rad = near_vertex ? arc.near_lat_rad : arc.far_lat_rad;

            if (negative)
            {
                if (box.lon_rad[1] <= vertex_lon_rad)
                    return cornerToSegment(1, 0, 1);
                if (box.lon[0] <= vertex_lon)
                    return Detail::meridian(std::fabs(vertex_lat_rad - box.lat_rad[0]));
                return cornerToSegment(0, 0, 0);
            }

            if (box.lon_rad[0] >= vertex_lon_rad)
                return cornerToSegment(0, 0, 0);
            if (box.lon[1] >= vertex_lon)
                return Detail::meridian(std::fabs(vertex_lat_rad - box.lat_rad[0]));
            return cornerToSegment(1, 0, 1);
        }
    };

    /// The first point as it was given: a degenerate segment is this point.
    Detail::SpherePoint first;
    /// Reflected if `mirrored`, in the order of points.
    Detail::SpherePoint endpoints[2];
    bool degenerate;
    bool mirrored = false;
    bool negative_slope = false;

    Track tracks[2];
    Normal normal;
    Below below;
};

}


/** Whether two segments have a common point, and whether a point lies on a segment.
  *
  * The answers reproduce `boost::geometry::intersects(segment, segment)` and `!boost::geometry::disjoint(point, segment)`
  * of Boost.Geometry with the default strategies, including every decision that is made with a tolerance
  * (nearly touching, nearly collinear and nearly degenerate segments), so they are not always what exact arithmetic
  * would give, and they depend on the order of the segments and of the endpoints of a segment.
  *
  * The distance between two segments is zero if and only if `segmentsIntersect` is true, so every bit of the distance
  * between lines and polygons depends on these predicates.
  */
namespace SegmentIntersects
{

/// The segments from `a1` to `a2` and from `b1` to `b2` have a common point.
template <typename CS>
bool segmentsIntersect(const Point & a1, const Point & a2, const Point & b1, const Point & b2);

/// `point` lies on the segment from `s1` to `s2`.
template <typename CS>
bool pointIntersectsSegment(const Point & point, const Point & s1, const Point & s2);


/// The position of the coordinate `c` on a line relative to the interval that goes from `from` to `to`:
/// 0 - before `from`, 1 - at `from`, 2 - inside, 3 - at `to`, 4 - after `to`.
/// Only the comparisons with the ends of the interval are tolerant.
inline int positionValue(Float64 c, Float64 from, Float64 to)
{
    if (Math::equals(c, from))
        return 1;
    if (Math::equals(c, to))
        return 3;
    if (from < to)
        return c < from ? 0 : (c > to ? 4 : 2);
    return c > from ? 0 : (c < to ? 4 : 2);
}

/// The ratio `numerator / denominator` is within [0, 1]. It is decided without the division and without a tolerance.
inline bool ratioOnSegment(Float64 numerator, Float64 denominator)
{
    if (denominator < 0)
    {
        numerator = -numerator;
        denominator = -denominator;
    }
    return numerator >= 0 && numerator <= denominator;
}

/// Two segments on one line, given by the positions (`positionValue`) of the endpoints of each of them
/// relative to the other one, have a common point.
inline bool collinearSegmentsIntersect(int a1_wrt_b, int a2_wrt_b, int b1_wrt_a, int b2_wrt_a)
{
    if ((a1_wrt_b < 1 && a2_wrt_b < 1) || (a1_wrt_b > 3 && a2_wrt_b > 3))
        return false;

    /// A common point is an endpoint of the first segment that is on the second one, or an endpoint of the second
    /// segment that is strictly inside the first one. The positions are calculated independently with a tolerance,
    /// so it is possible that there is none although the first segment was not found to be aside of the second one.
    return (a1_wrt_b >= 1 && a1_wrt_b <= 3) || b1_wrt_a == 2 || (a2_wrt_b >= 1 && a2_wrt_b <= 3) || b2_wrt_a == 2;
}


/// Cartesian coordinates.

/// The ranges of one coordinate of two segments are apart by more than the tolerance.
inline bool disjointByRange(Float64 a1, Float64 a2, Float64 b1, Float64 b2)
{
    if (a1 > a2)
        std::swap(a1, a2);
    if (b1 > b2)
        std::swap(b1, b2);
    return Math::smaller(a2, b1) || Math::smaller(b2, a1);
}

template <>
inline bool segmentsIntersect<Cartesian>(const Point & a1, const Point & a2, const Point & b1, const Point & b2)
{
    using Equals = PointEquals<Cartesian>;

    /// Most pairs of segments are far apart, so this check goes first.
    ///
    /// Boost.Geometry does it second: before it, two segments of zero length are compared as points (see below).
    /// The order does not matter, because the ranges of two segments are never apart if a point of one segment
    /// is equal to a point of the other one: when two coordinates `x <= y` are equal within the tolerance,
    /// any two doubles `x <= u < v <= y` are equal within the tolerance too. Indeed, the tolerance of `u` and `v`
    /// can be less than the one of `x` and `y` only if it is relative to the end with the larger magnitude,
    /// say to `y > 1`, and `v < y`. Then `y - x <= eps * y`, which is less than two units in the last place of `y`,
    /// so there is a double strictly between `x` and `y` only if `y` is a power of two and `x` is two doubles below it;
    /// then `u = x`, `v` is that double, and `v - u` is a half of `eps * y`, which is less than `eps * v`.
    if (disjointByRange(a1.x, a2.x, b1.x, b2.x) || disjointByRange(a1.y, a2.y, b1.y, b2.y))
        return false;

    const bool a_is_point = Equals::apply(a1, a2);
    const bool b_is_point = Equals::apply(b1, b2);

    /// Yes, the first point of one segment is compared to the second point of the other one.
    if (a_is_point && b_is_point)
        return Equals::apply(a1, b2);

    const int side_a1 = Side<Cartesian>::apply(b1, b2, a1);
    const int side_a2 = Side<Cartesian>::apply(b1, b2, a2);
    if (side_a1 * side_a2 == 1)
        return false;

    const int side_b1 = Side<Cartesian>::apply(a1, a2, b1);
    const int side_b2 = Side<Cartesian>::apply(a1, a2, b2);
    if (side_b1 * side_b2 == 1)
        return false;

    const Float64 dx_a = a2.x - a1.x;
    const Float64 dx_b = b2.x - b1.x;
    const Float64 dy_a = a2.y - a1.y;
    const Float64 dy_b = b2.y - b1.y;

    if (!(side_a1 == 0 && side_a2 == 0 && side_b1 == 0 && side_b2 == 0))
    {
        /// The segments are not on one line according to the sides, so they cross or share an endpoint,
        /// unless the denominator of the intersection point vanishes: then they are treated as collinear.
        /// (Boost.Geometry also checks the denominator calculated for the other segment, which is exactly the opposite number.)
        const Float64 denominator = dx_a * dy_b - dy_a * dx_b;
        if (!Math::equalsByFactor(denominator, 0.0, Math::toleranceFactor(dx_a, dy_a, dx_b, dy_b)))
            return true;
    }

    /// Collinear segments are compared by the coordinate along which they are longer.
    bool use_x;
    if (a_is_point)
        use_x = std::fabs(dx_b) >= std::fabs(dy_b);
    else if (b_is_point)
        use_x = std::fabs(dx_a) >= std::fabs(dy_a);
    else
    {
        const Float64 min_dx = std::min(std::fabs(dx_a), std::fabs(dx_b));
        const Float64 min_dy = std::min(std::fabs(dy_a), std::fabs(dy_b));
        if (min_dx == min_dy)
        {
            /// One segment is exactly vertical and the other one is exactly horizontal, but they were found collinear
            /// because their points are within the tolerance: it counts as an intersection.
            if (!(min_dx > 0))
                return true;
            use_x = true;
        }
        else
            use_x = min_dx > min_dy;
    }

    const Float64 oa_1 = use_x ? a1.x : a1.y;
    const Float64 oa_2 = use_x ? a2.x : a2.y;
    const Float64 ob_1 = use_x ? b1.x : b1.y;
    const Float64 ob_2 = use_x ? b2.x : b2.y;

    if (a_is_point)
        return ratioOnSegment(oa_1 - ob_1, ob_2 - ob_1);
    if (b_is_point)
        return ratioOnSegment(ob_1 - oa_1, oa_2 - oa_1);

    return collinearSegmentsIntersect(
        positionValue(oa_1, ob_1, ob_2), positionValue(oa_2, ob_1, ob_2), positionValue(ob_1, oa_1, oa_2), positionValue(ob_2, oa_1, oa_2));
}

/// A necessary condition for `segmentsIntersect<Cartesian>(a1, a2, b1, b2)`, for one coordinate:
/// `[min_a, max_a]` contains this coordinate of `a1` and `a2`, and `[min_b, max_b]` contains this coordinate of `b1` and `b2`
/// (the exact ranges of the segments or any wider ranges, such as the ranges of a group of segments).
/// If it is false, the segments do not intersect.
///
/// Why it holds with these exact floating-point expressions. The predicate is true only if `disjointByRange` is false
/// for the coordinate: for the exact ranges `[lo_a, hi_a]` and `[lo_b, hi_b]` of the two segments, `hi_a >= lo_b` or
/// `fl(lo_b - hi_a) <= eps * max(|lo_b|, |hi_a|, 1)`, where `eps` is the machine epsilon and `fl` is the rounding;
/// and the same for `lo_a - hi_b`. For wider ranges, `min_b - max_a <= lo_b - hi_a` and the rounding is monotonic;
/// the factor below is not less than `max(|lo_b|, |hi_a|, 1)`, and the multiplication by `eps` is exact.
inline bool rangesCanIntersect(Float64 min_a, Float64 max_a, Float64 min_b, Float64 max_b)
{
    const Float64 factor = std::max(
        std::max(std::max(std::max(std::fabs(min_a), std::fabs(max_a)), std::fabs(min_b)), std::fabs(max_b)), 1.0);
    const Float64 tolerance = std::numeric_limits<Float64>::epsilon() * factor;
    return min_b - max_a <= tolerance && min_a - max_b <= tolerance;
}

/// A necessary condition for `segmentsIntersect<Cartesian>` of a segment inside the box `a` with a segment inside the box `b`:
/// if it is false, the segments do not intersect. See `rangesCanIntersect`.
/// There is no such condition for the spherical coordinate system: see `segmentsIntersect` of two `SphericalSegment`.
inline bool boxesCanIntersect(const Box & a, const Box & b)
{
    return rangesCanIntersect(a.min_corner.x, a.max_corner.x, b.min_corner.x, b.max_corner.x)
        && rangesCanIntersect(a.min_corner.y, a.max_corner.y, b.min_corner.y, b.max_corner.y);
}

template <>
inline bool pointIntersectsSegment<Cartesian>(const Point & point, const Point & s1, const Point & s2)
{
    /// This is one step of the winding number algorithm for a point in a polygon, which reports that the point
    /// touches the segment. The roles of the coordinates are different: `x` is compared with a tolerance
    /// to choose the case, and the decision is made by `y` or by the side.
    const bool eq1 = Math::equals(s1.x, point.x);
    const bool eq2 = Math::equals(s2.x, point.x);

    /// A vertical segment (within the tolerance): the comparison of `y` is exact.
    if (eq1 && eq2)
        return (s1.y <= point.y && s2.y >= point.y) || (s2.y <= point.y && s1.y >= point.y);

    /// The point is above or below an endpoint: it must be that endpoint.
    if (eq1)
        return Math::equals(point.y, s1.y);
    if (eq2)
        return Math::equals(point.y, s2.y);

    /// Strictly between the endpoints by `x`: it must be on the line.
    if ((s1.x < point.x && s2.x > point.x) || (s2.x < point.x && s1.x > point.x))
        return Side<Cartesian>::apply(s1, s2, point) == 0;

    return false;
}


/// Spherical coordinates: the unit sphere, the longitude `x` and the latitude `y` in degrees.

struct Vector3
{
    Float64 x;
    Float64 y;
    Float64 z;
};

/// The order of the additions is the one of Boost.Geometry: the result depends on it.
inline Float64 dot(const Vector3 & a, const Vector3 & b)
{
    return a.x * b.x + (a.y * b.y + a.z * b.z);
}

inline Vector3 cross(const Vector3 & a, const Vector3 & b)
{
    return Vector3{a.y * b.z - a.z * b.y, a.z * b.x - a.x * b.z, a.x * b.y - a.y * b.x};
}

inline constexpr Float64 degrees_to_radians = std::numbers::pi / 180.0;

/// The point of the unit sphere as a vector. The longitude and the latitude are used as they are, without normalization.
inline Vector3 toVector(const Point & point)
{
    const Float64 lon = point.x * degrees_to_radians;
    const Float64 lat = point.y * degrees_to_radians;
    const Float64 cos_lat = std::cos(lat);
    return Vector3{cos_lat * std::cos(lon), cos_lat * std::sin(lon), std::sin(lat)};
}

/// The form in which points on the sphere are compared: the longitude is brought to (-180, 180],
/// and it is 0 at the poles. The latitude is not changed.
inline Point normalizeForComparison(const Point & point)
{
    /// The antimeridian is recognized with the tolerance of the single precision.
    constexpr Float64 tolerance = static_cast<Float64>(std::numeric_limits<float>::epsilon());

    Float64 lon = point.x;
    if (std::fabs(std::fabs(lon) - 180.0) <= tolerance)
        lon = 180.0;
    else if (lon > 180.0)
    {
        lon = std::fmod(lon + 180.0, 360.0) - 180.0;
        if (std::fabs(lon + 180.0) <= tolerance)
            lon = 180.0;
    }
    else if (lon < -180.0)
    {
        /// The result can be close to -180 here: it is left as is.
        lon = std::fmod(lon - 180.0, 360.0) + 180.0;
    }

    if (Math::equals(std::fabs(point.y), 90.0))
        lon = 0.0;

    return Point(lon, point.y);
}

/// The points, already in the form of `normalizeForComparison`, coincide.
inline bool normalizedPointsEqual(const Point & a, const Point & b)
{
    return Math::equals(a.x, b.x) && Math::equals(a.y, b.y);
}

/// What `segmentsIntersect` needs to know about an endpoint of a segment. It depends on the point only,
/// so it can be calculated once for a vertex and used for both segments that meet in it.
struct SphericalPoint
{
    Point normalized;
    Vector3 vector;

    SphericalPoint() = default;
    explicit SphericalPoint(const Point & point) : normalized(normalizeForComparison(point)), vector(toVector(point)) {}
};

/// What `segmentsIntersect` needs to know about one segment. It depends on the segment only,
/// so it can be calculated once and used for every pair with this segment: the result is the same
/// as of `segmentsIntersect<Spherical>` with the four points, which makes these structures itself.
/// The direction matters: the segment from the second point to the first one is another `SphericalSegment`.
struct SphericalSegment
{
    /// The members that `decideBySides` reads go first: most pairs of segments need nothing else.

    /// The normal of the plane of the great circle: the cross product of the endpoints, not normalized.
    /// The side of a point relative to the segment is decided with it, so the tolerance of the side
    /// is larger for shorter segments.
    Vector3 normal;
    /// The endpoints.
    Vector3 vector1;
    Vector3 vector2;
    /// The endpoints have equal coordinates.
    bool equal_endpoints = false;
    /// The endpoints have equal coordinates, or they have different coordinates but coincide as vectors
    /// (near a pole; or the segment is shorter than about 1.2e-6 degree).
    bool degenerate = false;
    /// `degenerate`, or the normal vanishes: the endpoints are opposite points of the sphere.
    /// Such a segment is treated as its first point.
    bool is_point = false;

    /// One minus the cosine of the angle between the endpoints: from 0 to 2. It is 0 if `degenerate`.
    Float64 length = 0;
    /// The unit normal if the segment is not a point, `normal` otherwise.
    Vector3 plane_normal;
    /// The endpoints in the form of `normalizeForComparison`.
    Point normalized1;
    Point normalized2;

    SphericalSegment() = default;

    SphericalSegment(const SphericalPoint & p1, const SphericalPoint & p2) : SphericalSegment(p1, p2, true) {}

    /// With `with_plane = false`, `plane_normal` and `is_point` are not valid until `calculatePlane` is called:
    /// `decideBySides` does not need them, and it rejects most pairs.
    SphericalSegment(const SphericalPoint & p1, const SphericalPoint & p2, bool with_plane)
        : normal(cross(p1.vector, p2.vector))
        , vector1(p1.vector)
        , vector2(p2.vector)
        , plane_normal(normal)
        , normalized1(p1.normalized)
        , normalized2(p2.normalized)
    {
        equal_endpoints = normalizedPointsEqual(normalized1, normalized2);
        degenerate = equal_endpoints;
        if (!degenerate)
        {
            length = -dot(vector1, vector2) + 1.0;
            if (Math::equals(length, 0.0))
            {
                degenerate = true;
                length = 0;
            }
        }

        is_point = degenerate;
        if (with_plane)
            calculatePlane();
    }

    void calculatePlane()
    {
        if (degenerate)
            return;

        const Float64 normal_length = std::sqrt(dot(normal, normal));
        if (Math::equals(normal_length, 0.0))
            is_point = true;
        else
            plane_normal = Vector3{normal.x / normal_length, normal.y / normal_length, normal.z / normal_length};
    }
};

/// 1 if the point is on the left of the plane with this normal, -1 if it is on the right, 0 if it is on the plane.
inline int sideValue(const Vector3 & normal, const Vector3 & point)
{
    const Float64 d = dot(normal, point);
    return Math::equals(d, 0.0) ? 0 : (d > 0 ? 1 : -1);
}

/// The sides of the endpoints of the segment `a` relative to the plane of `b`, and of the endpoints of `b`
/// relative to the plane of `a`. They are not calculated (zero) relative to a degenerate segment.
struct Sides
{
    int a1 = 0;
    int a2 = 0;
    int b1 = 0;
    int b2 = 0;
};

/// The position of a point of the great circle of the segment, measured from the first endpoint in the direction
/// of the segment: one minus the cosine of the angle, negative for the points behind the first endpoint.
/// It is within (-2, 2]. It is comparable with `SphericalSegment::length`.
inline Float64 signedDistance(const SphericalSegment & segment, const Vector3 & point)
{
    const bool is_forward = dot(segment.plane_normal, cross(segment.vector1, point)) >= 0;
    Float64 dist = -dot(segment.vector1, point) + 1.0;
    if (!is_forward)
        dist = -dist;
    if (dist <= -2.0)
        dist += 4.0;
    return dist;
}

/// The distance (in the units of `signedDistance`) is small enough to check whether two points coincide.
/// It corresponds to about 0.008 degrees.
inline bool isNear(Float64 dist)
{
    return std::fabs(dist) <= 0.00000001;
}

inline bool isEndpointEqual(Float64 dist, const Point & normalized_endpoint, const Point & normalized_point)
{
    return isNear(dist) && (Math::equals(dist, 0.0) || normalizedPointsEqual(normalized_endpoint, normalized_point));
}

/// The position (`dist`, as `signedDistance`) of a point relative to a segment, when the point is considered to be
/// on the great circle of the segment. The point is given in the form of `normalizeForComparison` and as a vector.
/// The position is snapped to the endpoints of the segment if the point coincides with one of them.
/// Returns whether the point is on the segment.
/// `other_end` is the second endpoint of a degenerate segment whose first endpoint is the point: if it coincides
/// with an endpoint of `segment`, the point is on the segment too.
inline bool collinearPosition(
    const SphericalSegment & segment, const Point & normalized_point, const Vector3 & point, Float64 & dist,
    const Vector3 * other_end = nullptr)
{
    dist = signedDistance(segment, point);

    if (isEndpointEqual(dist, segment.normalized1, normalized_point))
    {
        dist = 0;
        return true;
    }
    if (isEndpointEqual(segment.length - dist, segment.normalized2, normalized_point))
    {
        dist = segment.length;
        return true;
    }

    if (other_end)
    {
        const Float64 other_dist = signedDistance(segment, *other_end);
        if (Math::equals(other_dist, 0.0))
        {
            dist = 0;
            return true;
        }
        if (Math::equals(segment.length - other_dist, 0.0))
        {
            dist = segment.length;
            return true;
        }
    }

    return ratioOnSegment(dist, segment.length);
}

/// How far the position `dist` is outside of a segment of the length `length`.
inline Float64 distanceOutside(Float64 length, Float64 dist)
{
    if (dist < 0)
        return -dist;
    if (dist > length)
        return dist - length;
    return 0;
}

/// Two segments that are not on one great circle: the great circles intersect in two opposite points,
/// and one of them must be on both segments, or near their endpoints that coincide or lie on the other segment.
inline bool crossingSegmentsIntersect(const SphericalSegment & a, const SphericalSegment & b, const Sides & sides)
{
    Vector3 ip = cross(a.plane_normal, b.plane_normal);
    const Float64 ip_length = std::sqrt(dot(ip, ip));
    ip = Vector3{ip.x / ip_length, ip.y / ip_length, ip.z / ip_length};

    /// Of the two points, the one closer to the first segment is taken.
    Float64 dist_a1_ip = signedDistance(a, ip);
    const Float64 outside = distanceOutside(a.length, dist_a1_ip);
    if (outside > 0)
    {
        /// The position of the opposite point.
        Float64 dist_a1_opposite = dist_a1_ip - 2.0;
        if (dist_a1_opposite <= -2.0)
            dist_a1_opposite += 4.0;

        if (distanceOutside(a.length, dist_a1_opposite) < outside)
        {
            dist_a1_ip = dist_a1_opposite;
            ip = Vector3{-ip.x, -ip.y, -ip.z};
        }
    }

    const bool is_on_a = ratioOnSegment(dist_a1_ip, a.length);
    const bool is_near_a1 = isNear(dist_a1_ip);
    const bool is_near_a2 = isNear(a.length - dist_a1_ip);
    if (!(is_on_a || is_near_a1 || is_near_a2))
        return false;

    const Float64 dist_b1_ip = signedDistance(b, ip);
    const bool is_on_b = ratioOnSegment(dist_b1_ip, b.length);
    const bool is_near_b1 = isNear(dist_b1_ip);
    const bool is_near_b2 = isNear(b.length - dist_b1_ip);
    if (!(is_on_b || is_near_b1 || is_near_b2))
        return false;

    /// The intersection point is near endpoints that coincide.
    if (is_near_a1)
    {
        if (is_near_b1 && normalizedPointsEqual(a.normalized1, b.normalized1))
            return true;
        if (is_near_b2 && normalizedPointsEqual(a.normalized1, b.normalized2))
            return true;
    }
    if (is_near_a2)
    {
        if (is_near_b1 && normalizedPointsEqual(a.normalized2, b.normalized1))
            return true;
        if (is_near_b2 && normalizedPointsEqual(a.normalized2, b.normalized2))
            return true;
    }

    /// The intersection point is on one segment and near an endpoint of the other segment that lies on the plane of the former.
    if (is_on_a && ((is_near_b1 && sides.b1 == 0) || (is_near_b2 && sides.b2 == 0)))
        return true;
    if (is_on_b && ((is_near_a1 && sides.a1 == 0) || (is_near_a2 && sides.a2 == 0)))
        return true;

    return is_on_a && is_on_b;
}

/// The first part of `segmentsIntersect`, which does not need the planes (`SphericalSegment::calculatePlane`):
/// two scalar products for each segment. Returns true if the answer is known, and it is in `result`.
/// It rejects almost all pairs of distant segments: the endpoints of one segment are strictly on one side of the other one.
inline bool decideBySides(const SphericalSegment & a, const SphericalSegment & b, Sides & sides, bool & result)
{
    /// Yes, the first point of one segment is compared to the second point of the other one.
    if (a.equal_endpoints && b.equal_endpoints)
    {
        result = normalizedPointsEqual(a.normalized1, b.normalized2);
        return true;
    }

    if (!b.degenerate)
    {
        sides.a1 = sideValue(b.normal, a.vector1);
        sides.a2 = sideValue(b.normal, a.vector2);
        if (sides.a1 * sides.a2 == 1)
        {
            result = false;
            return true;
        }
    }

    if (!a.degenerate)
    {
        sides.b1 = sideValue(a.normal, b.vector1);
        sides.b2 = sideValue(a.normal, b.vector2);
        if (sides.b1 * sides.b2 == 1)
        {
            result = false;
            return true;
        }
    }

    return false;
}

/// The second part of `segmentsIntersect`, for the pairs that `decideBySides` did not decide.
inline bool decideByPlanes(const SphericalSegment & a, const SphericalSegment & b, Sides sides)
{
    /// A segment between opposite points of the sphere has no plane.
    if (!a.degenerate && a.is_point && (sides.a1 == 0 || sides.a2 == 0))
    {
        sides.a1 = 0;
        sides.a2 = 0;
    }
    if (!b.degenerate && b.is_point && (sides.b1 == 0 || sides.b2 == 0))
    {
        sides.b1 = 0;
        sides.b2 = 0;
    }

    if (a.is_point && b.is_point)
        return normalizedPointsEqual(a.normalized1, b.normalized2);

    /// The segments are on one great circle if both endpoints of one of them are on the plane of the other one
    /// (in particular, always if one of them is degenerate: its plane is not used), or if the planes coincide.
    bool collinear = (sides.a1 == 0 && sides.a2 == 0) || (sides.b1 == 0 && sides.b2 == 0);
    if (!collinear)
        collinear = Math::equals(std::fabs(dot(a.plane_normal, b.plane_normal)), 1.0);

    if (!collinear)
    {
        if (a.is_point || b.is_point)
            return false;
        return crossingSegmentsIntersect(a, b, sides);
    }

    /// A point and a segment: when the endpoints of the degenerate segment have different coordinates, both are tried.
    const bool check_other_end = a.degenerate != a.equal_endpoints || b.degenerate != b.equal_endpoints;
    Float64 dist;
    if (a.is_point)
        return collinearPosition(b, a.normalized1, a.vector1, dist, check_other_end ? &a.vector2 : nullptr);
    if (b.is_point)
        return collinearPosition(a, b.normalized1, b.vector1, dist, check_other_end ? &b.vector2 : nullptr);

    Float64 dist_a1_b1;
    Float64 dist_a1_b2;
    Float64 dist_b1_a1;
    Float64 dist_b1_a2;
    collinearPosition(a, b.normalized1, b.vector1, dist_a1_b1);
    collinearPosition(a, b.normalized2, b.vector2, dist_a1_b2);
    collinearPosition(b, a.normalized1, a.vector1, dist_b1_a1);
    collinearPosition(b, a.normalized2, a.vector2, dist_b1_a2);

    return collinearSegmentsIntersect(
        positionValue(0.0, dist_a1_b1, dist_a1_b2),
        positionValue(a.length, dist_a1_b1, dist_a1_b2),
        positionValue(0.0, dist_b1_a1, dist_b1_a2),
        positionValue(b.length, dist_b1_a1, dist_b1_a2));
}

/** The same as `segmentsIntersect<Spherical>` for the segments the structures were made of.
  *
  * No necessary condition by the coordinates or by the distance between the segments exists (so a pair of segments
  * cannot be skipped because the segments are far apart): two segments of one great circle (within the tolerance
  * of the side) are compared by the positions of their endpoints on a line that is the circle cut at the point
  * opposite to the first endpoint of a segment. If the other segment passes through that opposite point,
  * its ends are at the two ends of the line and the whole line is between them. So the segment of the equator
  * from the longitude 0 to 10 "intersects" the segment of the equator from 170 to -170 (but not in the other order),
  * and so do segments of the meridians 0 and 180.
  * What is cheap is `decideBySides`, the first step here.
  */
inline bool segmentsIntersect(const SphericalSegment & a, const SphericalSegment & b)
{
    Sides sides;
    bool result;
    if (decideBySides(a, b, sides, result))
        return result;
    return decideByPlanes(a, b, sides);
}

template <>
inline bool segmentsIntersect<Spherical>(const Point & a1, const Point & a2, const Point & b1, const Point & b2)
{
    /// The planes are calculated only if the sides do not decide.
    SphericalSegment a(SphericalPoint(a1), SphericalPoint(a2), false);
    SphericalSegment b(SphericalPoint(b1), SphericalPoint(b2), false);

    Sides sides;
    bool result;
    if (decideBySides(a, b, sides, result))
        return result;

    a.calculatePlane();
    b.calculatePlane();
    return decideByPlanes(a, b, sides);
}


/// The longitude in degrees brought to (-180, 180]; the antimeridian is recognized with the usual tolerance.
inline Float64 normalizeLongitude(Float64 lon)
{
    if (Math::equals(std::fabs(lon), 180.0))
        return 180.0;

    if (lon > 180.0)
    {
        lon = std::fmod(lon + 180.0, 360.0) - 180.0;
        if (Math::equals(lon, -180.0))
            lon = 180.0;
    }
    else if (lon < -180.0)
        lon = std::fmod(lon - 180.0, 360.0) + 180.0;

    return lon;
}

/// The difference of the longitudes, from `from` to `to`, in (-180, 180].
inline Float64 longitudeDistance(Float64 from, Float64 to)
{
    return normalizeLongitude(to - from);
}

inline bool longitudesEqual(Float64 lon1, Float64 lon2)
{
    return Math::equals(longitudeDistance(lon1, lon2), 0.0);
}

/// 1 if `p` is on the left of the great circle from `p1` to `p2`, -1 if it is on the right, 0 if it is on the circle.
/// This is the side that the point in polygon algorithm uses. It is the same value as `sideValue` in exact arithmetic,
/// but the operations are in another order, so the results differ for points near the circle.
inline int sideOfGreatCircle(const Point & p1, const Point & p2, const Point & p)
{
    const Float64 lambda1 = p1.x * degrees_to_radians;
    const Float64 delta1 = p1.y * degrees_to_radians;
    const Float64 lambda2 = p2.x * degrees_to_radians;
    const Float64 delta2 = p2.y * degrees_to_radians;
    const Float64 lambda = p.x * degrees_to_radians;
    const Float64 delta = p.y * degrees_to_radians;

    const Float64 cos_delta1 = std::cos(delta1);
    const Float64 c1x = cos_delta1 * std::cos(lambda1);
    const Float64 c1y = cos_delta1 * std::sin(lambda1);
    const Float64 c1z = std::sin(delta1);

    const Float64 cos_delta2 = std::cos(delta2);
    const Float64 c2x = cos_delta2 * std::cos(lambda2);
    const Float64 c2y = cos_delta2 * std::sin(lambda2);
    const Float64 c2z = std::sin(delta2);

    const Float64 cos_delta = std::cos(delta);

    const Float64 dist
        = (c1y * c2z - c1z * c2y) * cos_delta * std::cos(lambda)
        + (c1z * c2x - c1x * c2z) * cos_delta * std::sin(lambda)
        + (c1x * c2y - c1y * c2x) * std::sin(delta);

    return Math::equals(dist, 0.0) ? 0 : (dist > 0 ? 1 : -1);
}

template <>
inline bool pointIntersectsSegment<Spherical>(const Point & point, const Point & s1, const Point & s2)
{
    /// This is one step of the winding number algorithm for a point in a polygon on the sphere, which reports
    /// that the point touches the segment. The segment is classified by the longitudes of its endpoints
    /// relative to the longitude of the point and to the opposite longitude; only if the point is strictly
    /// between them by the longitude, the side relative to the great circle decides.

    const Float64 p_lon = point.x;
    const Float64 p_lat = point.y;
    const Float64 s1_lon = s1.x;
    const Float64 s1_lat = s1.y;
    const Float64 s2_lon = s2.x;
    const Float64 s2_lat = s2.y;

    const bool eq1_strict = longitudesEqual(s1_lon, p_lon);
    const bool eq2_strict = longitudesEqual(s2_lon, p_lon);
    bool eq1_anti = false;
    bool eq2_anti = false;

    const Float64 anti_p_lon = p_lon + (p_lon <= 0 ? 180.0 : -180.0);

    bool eq1 = eq1_strict || (eq1_anti = longitudesEqual(s1_lon, anti_p_lon));
    bool eq2 = eq2_strict || (eq2_anti = longitudesEqual(s2_lon, anti_p_lon));

    /// The longitudes of the endpoints differ by 180 degrees: the segment goes through a pole.
    const bool s_antipodal = Math::equals(longitudeDistance(s1_lon, s2_lon), 180.0);
    if (s_antipodal)
    {
        eq1 = eq2 = eq1 || eq2;
        if (Math::equals(std::fabs(p_lat), 90.0))
            eq1 = eq2 = true;
    }

    /// Whether the search continues with the general case after the special cases below.
    bool general_case = true;

    /// A segment from a pole along the meridian of the point. Here the comparison of the longitudes is exact,
    /// and the endpoint that is not a pole is not on the segment.
    bool from_pole_checked = false;
    if (longitudeDistance(s2_lon, p_lon) == 0)
    {
        const bool s1_north = Math::equals(s1_lat, 90.0);
        const bool s1_south = Math::equals(s1_lat, -90.0);
        if (s1_north || s1_south)
        {
            if (s1_south ? s2_lat > p_lat : s2_lat < p_lat)
                return true;
            from_pole_checked = true;
        }
    }
    if (!from_pole_checked && longitudeDistance(s1_lon, p_lon) == 0)
    {
        const bool s2_north = Math::equals(s2_lat, 90.0);
        const bool s2_south = Math::equals(s2_lat, -90.0);
        if (s2_north || s2_south)
        {
            if (s2_south ? s1_lat > p_lat : s1_lat < p_lat)
                return true;
            from_pole_checked = true;
        }
    }

    /// A segment along the meridian of the point or along the opposite meridian.
    if (!from_pole_checked && eq1 && eq2)
    {
        if (!s_antipodal)
        {
            /// The comparison of the latitudes is exact. A segment on the opposite meridian does not contain the point.
            return ((s1_lat <= p_lat && s2_lat >= p_lat) || (s2_lat <= p_lat && s1_lat >= p_lat)) && (!eq1_anti || !eq2_anti);
        }

        if (180.0 - s1_lat - s2_lat <= 180.0)
        {
            /// Through the north pole.
            if ((eq1_strict && s1_lat <= p_lat) || (eq2_strict && s2_lat <= p_lat) || Math::equals(p_lat, 90.0))
                return true;
            general_case = !eq1_strict && !eq2_strict && Math::equals(p_lat, -90.0);
        }
        else
        {
            /// Through the south pole.
            if ((eq1_strict && s1_lat >= p_lat) || (eq2_strict && s2_lat >= p_lat) || Math::equals(p_lat, -90.0))
                return true;
            general_case = !eq1_strict && !eq2_strict && Math::equals(p_lat, 90.0);
        }
    }

    if (!general_case)
        return false;

    const bool s1_is_pole = Math::equals(std::fabs(s1_lat), 90.0);
    const bool s2_is_pole = Math::equals(std::fabs(s2_lat), 90.0);
    if (s1_is_pole && s2_is_pole)
        return false;

    /// A segment through a pole that got here does not contain the point: the point is on one side of it.
    if (s_antipodal)
        return false;

    /// The longitude of a pole is replaced by an arbitrary one that differs from the longitude of the point.
    const Float64 s1_lon_fixed = s1_is_pole ? (p_lon != 0 ? 0.0 : 1.0) : s1_lon;
    const Float64 s2_lon_fixed = s2_is_pole ? (p_lon != 0 ? 0.0 : 1.0) : s2_lon;

    const Float64 s1_p = longitudeDistance(s1_lon_fixed, p_lon);
    const Float64 s1_s2 = longitudeDistance(s1_lon_fixed, s2_lon_fixed);

    if (eq1 || eq2)
    {
        /// The point is on the meridian of an endpoint (or on the opposite one, then it is not on the segment):
        /// it must be that endpoint by the latitude, or it must be on the parallel through it,
        /// which is represented by one degree of a great circle to the east or to the west.
        if (longitudesEqual(p_lon + 180.0, eq1 ? s1_lon_fixed : s2_lon_fixed))
            return false;

        const Point & endpoint = eq1 ? s1 : s2;
        if (Math::equals(p_lat, endpoint.y))
            return true;

        const Float64 shifted_lon = normalizeLongitude(s1_s2 < 0 ? endpoint.x - 1.0 : endpoint.x + 1.0);
        return sideOfGreatCircle(endpoint, Point(shifted_lon, endpoint.y), point) == 0;
    }

    /// Strictly between the endpoints by the longitude: it must be on the great circle.
    if (Math::sign(s1_p) == Math::sign(s1_s2) && std::fabs(s1_p) < std::fabs(s1_s2))
        return sideOfGreatCircle(s1, s2, point) == 0;

    return false;
}

}


/** The position of a point relative to a ring, a polygon or a multi-polygon:
  * 1 if the point is inside, 0 if it is on the boundary, -1 if it is outside.
  *
  * The answers reproduce `boost::geometry::detail::within::point_in_geometry` with the default strategies
  * (`cartesian_winding` and `spherical_winding`) for every input, including the points that are on the boundary
  * or near it only within a tolerance, and including invalid geometries (self-intersecting rings, holes outside
  * of the exterior ring, overlapping polygons), for which the answer is not a geometric fact but
  * the outcome of the procedure below.
  *
  * The procedure is the winding rule. The segments of a ring are visited in order. A segment matters
  * if the vertical line through the point (the meridian of the point on the sphere) passes through it;
  * then the point is on the left of the segment, on the right of it, or on the segment itself.
  * A segment that passes the point on the appropriate side winds around it: it adds 2 or -2 to a counter
  * depending on its direction (1 or -1 if the segment only starts or ends on the vertical line: the adjacent segment
  * adds the other half or takes it back). The point is outside if the counter is zero in the end.
  *
  * Rings are expected to be closed (the last point repeats the first one): the segments are the pairs of
  * consecutive points, and no segment is added between the last and the first point.
  * In the plane the orientation of a ring does not matter. On the sphere it matters for a ring that goes
  * around the globe: if it goes to the west, the points to the north of it are inside (it is a ring around
  * the north pole), and if it goes to the east, the points to the south of it are.
  */
namespace PointInAreal
{

/// A closed ring with fewer points has neither an interior nor a boundary: every point is outside of it.
inline constexpr size_t min_ring_size = 4;

/// The state of the winding rule for one point and one ring:
///     Winding<CS> winding(point);
///     Vertex vertex(ring_point): what is known about a point of the ring relative to the point;
///         it is calculated once, although a point of the ring is an end of two segments;
///     bool apply(s1, s2): takes the segment into account; false if the point is on the segment,
///         then the point is on the boundary of the ring, whatever the other segments are;
///     int result(): 1 or -1, if no segment contains the point.
template <typename CS>
struct Winding;


template <>
struct Winding<Cartesian>
{
    struct Vertex
    {
        Point point;
        /// Where it is relative to the vertical line through the point: -1 on the left, 1 on the right,
        /// 0 on the line, within the tolerance. Where the coordinates are not equal within the tolerance,
        /// they are compared exactly.
        int relation = 0;
    };

    explicit Winding(const Point & point_)
        : point(point_)
        , far_x(2 * std::numeric_limits<Float64>::epsilon() * std::max(std::fabs(point_.x), 1.0))
    {
    }

    Vertex vertex(const Point & ring_point) const
    {
        /// The tolerance of the comparison is the machine epsilon multiplied by the largest of the two magnitudes and of 1.
        /// A difference above `far_x` is above this tolerance whatever the magnitude of the point of the ring is
        /// (if that magnitude is the largest one, it is so because of the difference itself), so most points of a ring
        /// are classified without the comparison with a tolerance.
        if (std::fabs(ring_point.x - point.x) > far_x || !Math::equals(ring_point.x, point.x))
            return Vertex{ring_point, ring_point.x > point.x ? 1 : -1};
        return Vertex{ring_point, 0};
    }

    bool apply(const Vertex & s1, const Vertex & s2)
    {
        const Float64 py = point.y;

        if (s1.relation == s2.relation)
        {
            /// The segment is on one side of the vertical line through the point.
            if (s1.relation != 0)
                return true;

            /// A segment along the vertical line through the point does not wind around the point.
            /// The point is on it if its `y` is between the ends: while `x` is compared with a tolerance,
            /// `y` is compared exactly here.
            const Float64 s1y = s1.point.y;
            const Float64 s2y = s2.point.y;
            return !((s1y <= py && s2y >= py) || (s2y <= py && s1y >= py));
        }

        /// How the segment passes the vertical line through the point: 2 from left to right, -2 from right to left,
        /// 1 and -1 if it only starts or ends on the line.
        int crossing;
        int side;
        if (s1.relation == 0 || s2.relation == 0)
        {
            crossing = s1.relation == 0 ? s2.relation : -s1.relation;

            /// The end of the segment is above or below the point. The side of the point is taken from that
            /// instead of the side of the line through the segment: for a nearly vertical segment whose end is
            /// equal to the `x` of the point only within the tolerance, the line can pass on the other side of the point.
            const Float64 end_y = s1.relation == 0 ? s1.point.y : s2.point.y;
            side = Math::equals(py, end_y) ? 0 : (py < end_y ? -crossing : crossing);
        }
        else
        {
            crossing = 2 * s2.relation;
            side = Side<Cartesian>::apply(s1.point, s2.point, point);
        }

        if (side == 0)
            return false;

        /// The segment goes to the right and the point is on its left, or the segment goes to the left
        /// and the point is on its right.
        if (side * crossing > 0)
            count += crossing;
        return true;
    }

    int result() const
    {
        return count == 0 ? -1 : 1;
    }

private:
    const Point point;
    /// See `vertex`.
    const Float64 far_x;
    int count = 0;
};


/// Longitudes and latitudes are in degrees. All comparisons of longitudes are made in degrees with the same operations
/// as in Boost.Geometry; only the side of a point relative to a great circle is calculated from radians.
/// The usual cases are decided by shortcuts that give the same values as the full calculations.

/// The same as `Math::equals(value, 0.0)`: the tolerance of a comparison with zero is the machine epsilon itself
/// (a larger value differs from zero by more than the epsilon multiplied by it).
inline bool equalsZero(Float64 value)
{
    return std::fabs(value) <= std::numeric_limits<Float64>::epsilon();
}

/// Brings a longitude, or a difference of longitudes, to (-180, 180].
/// A value equal to -180 or 180 within the tolerance becomes exactly 180.
inline Float64 normalizeLongitude(Float64 longitude)
{
    const Float64 abs_longitude = std::fabs(longitude);

    /// The usual case: such a value is neither outside of the range nor near its ends.
    if (abs_longitude < 179.0)
        return longitude;

    /// A value that is farther from the ends of the range is not equal to them within the tolerance.
    if (abs_longitude <= 181.0 && Math::equals(abs_longitude, 180.0))
        return 180.0;

    if (longitude > 180.0)
    {
        /// The remainder `fmod(x, 360)` of `x` in [360, 720) is `x - 360`, and this subtraction is exact:
        /// the library function is needed only for values that are more than a turn away.
        const Float64 shifted = longitude + 180.0;
        longitude = (shifted < 720.0 ? shifted - 360.0 : std::fmod(shifted, 360.0)) - 180.0;
        if (longitude < -179.0 && Math::equals(longitude, -180.0))
            return 180.0;
        return longitude;
    }

    if (longitude < -180.0)
    {
        /// Likewise. The remainder of -360 is -0 while the sum is +0, which makes no difference after the addition of 180.
        const Float64 shifted = longitude - 180.0;
        return (shifted > -720.0 ? shifted + 360.0 : std::fmod(shifted, 360.0)) + 180.0;
    }

    return longitude;
}

/// How far to the east the second longitude is from the first one, in (-180, 180].
inline Float64 longitudeDistanceSigned(Float64 longitude1, Float64 longitude2)
{
    return normalizeLongitude(longitude2 - longitude1);
}

inline bool longitudesEqual(Float64 longitude1, Float64 longitude2)
{
    return equalsZero(longitudeDistanceSigned(longitude1, longitude2));
}


/// On which side of the great circle through two points of a ring the point is: 1 on the left, -1 on the right,
/// 0 on the great circle (the "spherical side formula": the sign of the triple product of the three unit vectors).
/// The point is the same for all segments of a ring, so its part of the formula is calculated once,
/// and only when the first segment needs it: most segments of a ring do not.
struct SphericalSideOfPoint
{
    explicit SphericalSideOfPoint(const Point & point_) : point(point_) {}

    int apply(Float64 lon1, Float64 lat1, Float64 lon2, Float64 lat2)
    {
        const Float64 delta1 = lat1 * degrees_to_radians;
        const Float64 delta2 = lat2 * degrees_to_radians;
        return apply(lon1, std::cos(delta1), std::sin(delta1), lon2, std::cos(delta2), std::sin(delta2));
    }

    /// The same for two points of the same latitude.
    int applyOnParallel(Float64 lon1, Float64 lon2, Float64 lat)
    {
        const Float64 delta12 = lat * degrees_to_radians;
        const Float64 cos_delta12 = std::cos(delta12);
        const Float64 sin_delta12 = std::sin(delta12);
        return apply(lon1, cos_delta12, sin_delta12, lon2, cos_delta12, sin_delta12);
    }

private:
    /// The value is rounded in this division and in every conversion below in the same way as in Boost.Geometry.
    static constexpr Float64 degrees_to_radians = std::numbers::pi / 180.0;

    const Point point;
    bool prepared = false;
    Float64 cos_delta = 0;
    Float64 sin_delta = 0;
    Float64 cos_lambda = 0;
    Float64 sin_lambda = 0;

    int apply(Float64 lon1, Float64 cos_delta1, Float64 sin_delta1, Float64 lon2, Float64 cos_delta2, Float64 sin_delta2)
    {
        const Float64 lambda1 = lon1 * degrees_to_radians;
        const Float64 lambda2 = lon2 * degrees_to_radians;

        const Float64 c1x = cos_delta1 * std::cos(lambda1);
        const Float64 c1y = cos_delta1 * std::sin(lambda1);
        const Float64 c1z = sin_delta1;

        const Float64 c2x = cos_delta2 * std::cos(lambda2);
        const Float64 c2y = cos_delta2 * std::sin(lambda2);
        const Float64 c2z = sin_delta2;

        if (!prepared)
        {
            const Float64 lambda = point.x * degrees_to_radians;
            const Float64 delta = point.y * degrees_to_radians;
            cos_delta = std::cos(delta);
            sin_delta = std::sin(delta);
            cos_lambda = std::cos(lambda);
            sin_lambda = std::sin(lambda);
            prepared = true;
        }

        /// The order of the operations matters for the last bits, and the last bits decide near the great circle.
        const Float64 dist
            = (c1y * c2z - c1z * c2y) * cos_delta * cos_lambda
            + (c1z * c2x - c1x * c2z) * cos_delta * sin_lambda
            + (c1x * c2y - c1y * c2x) * sin_delta;

        return equalsZero(dist) ? 0 : (dist > 0 ? 1 : -1);
    }
};


template <>
struct Winding<Spherical>
{
    struct Vertex
    {
        Float64 lon = 0;
        Float64 lat = 0;
        /// How far to the east the point is from the vertex, in (-180, 180].
        Float64 lon_to_point = 0;
        /// It is on the meridian of the point, within the tolerance.
        bool on_meridian = false;
        /// It is not, but it is on the opposite meridian, within the tolerance.
        bool on_anti_meridian = false;
        /// It is a pole, within the tolerance; then its longitude means nothing.
        bool north = false;
        bool south = false;

        bool isPole() const { return north || south; }
    };

    explicit Winding(const Point & point_)
        : p_lon(point_.x)
        , p_lat(point_.y)
        , anti_p_lon(point_.x + (point_.x <= 0 ? 180.0 : -180.0))
        , side_of_point(point_)
    {
    }

    Vertex vertex(const Point & ring_point) const
    {
        Vertex res;
        res.lon = ring_point.x;
        res.lat = ring_point.y;
        res.lon_to_point = longitudeDistanceSigned(res.lon, p_lon);
        res.on_meridian = equalsZero(res.lon_to_point);
        res.on_anti_meridian = !res.on_meridian && longitudesEqual(res.lon, anti_p_lon);
        /// Only a latitude near 90 or -90 can be equal to it within the tolerance.
        if (std::fabs(res.lat) >= 89.0)
        {
            res.north = Math::equals(res.lat, 90.0);
            res.south = Math::equals(res.lat, -90.0);
        }
        return res;
    }

    bool apply(const Vertex & s1, const Vertex & s2)
    {
        /// The ends of the segment are on the great circle of the meridian of the point.
        bool eq1 = s1.on_meridian || s1.on_anti_meridian;
        bool eq2 = s2.on_meridian || s2.on_anti_meridian;

        /// A segment between opposite meridians goes through a pole, so it is a part of both meridians
        /// and has no direction to the east or to the west.
        const Float64 s_lon_diff = longitudeDistanceSigned(s1.lon, s2.lon);
        const bool s_antipodal = s_lon_diff > 179.0 && Math::equals(s_lon_diff, 180.0);
        if (s_antipodal)
        {
            eq1 = eq2 = eq1 || eq2;
            if (Math::equals(std::fabs(p_lat), 90.0))
                eq1 = eq2 = true;
        }

        /// A segment along the great circle of the meridian of the point does not wind around the point:
        /// it either contains the point or does not matter. There are exceptions, which fall through to counting.

        if (s2.lon_to_point == 0 && s1.isPole())
        {
            /// A segment from a pole along the meridian of the point (exactly that meridian: no tolerance here).
            /// The latitudes are compared strictly, so the other end of the segment is not on the segment for this check.
            if (s1.south ? s2.lat > p_lat : s2.lat < p_lat)
                return false;
        }
        else if (s1.lon_to_point == 0 && s2.isPole())
        {
            if (s2.south ? s1.lat > p_lat : s1.lat < p_lat)
                return false;
        }
        else if (eq1 && eq2)
        {
            if (!s_antipodal)
            {
                /// A segment of a meridian. If it is on the opposite meridian, the point is not on it.
                if (((s1.lat <= p_lat && s2.lat >= p_lat) || (s2.lat <= p_lat && s1.lat >= p_lat))
                    && (!s1.on_anti_meridian || !s2.on_anti_meridian))
                    return false;
                return true;
            }

            /// Through which pole does the segment go: by the shorter way.
            if (180.0 - s1.lat - s2.lat <= 180.0)
            {
                if ((s1.on_meridian && s1.lat <= p_lat) || (s2.on_meridian && s2.lat <= p_lat) || Math::equals(p_lat, 90.0))
                    return false;
                /// The opposite pole is counted as a point on a side of the segment.
                if (s1.on_meridian || s2.on_meridian || !Math::equals(p_lat, -90.0))
                    return true;
            }
            else
            {
                if ((s1.on_meridian && s1.lat >= p_lat) || (s2.on_meridian && s2.lat >= p_lat) || Math::equals(p_lat, -90.0))
                    return false;
                if (s1.on_meridian || s2.on_meridian || !Math::equals(p_lat, 90.0))
                    return true;
            }
        }

        /// How the segment passes the meridian of the point, as in the plane: 2 to the east, -2 to the west,
        /// 1 and -1 if it starts or ends on the meridian, 0 if it does not reach it.
        /// A segment that passes the opposite meridian instead is counted separately (`is_anti`):
        /// it matters only for a ring that goes around the globe.

        const bool s1_is_pole = s1.isPole();
        const bool s2_is_pole = s2.isPole();
        if (s1_is_pole && s2_is_pole)
            return true;

        /// A pole takes an arbitrary longitude different from the longitude of the point.
        Float64 s1_lon = s1.lon;
        Float64 s2_lon = s2.lon;
        Float64 s1_p = s1.lon_to_point;
        if (s1_is_pole)
        {
            s1_lon = (p_lon != 0) ? 0.0 : 1.0;
            s1_p = longitudeDistanceSigned(s1_lon, p_lon);
        }
        if (s2_is_pole)
            s2_lon = (p_lon != 0) ? 0.0 : 1.0;

        int crossing;
        bool is_anti = false;
        if (s_antipodal)
        {
            crossing = s1_p < 0 ? -2 : 2;
        }
        else
        {
            const Float64 s1_s2 = (s1_is_pole || s2_is_pole) ? longitudeDistanceSigned(s1_lon, s2_lon) : s_lon_diff;

            if (eq1 || eq2)
            {
                crossing = s1_s2 < 0 ? -1 : 1;
                is_anti = longitudesEqual(p_lon + 180.0, eq1 ? s1_lon : s2_lon);
            }
            else if (Math::sign(s1_p) == Math::sign(s1_s2) && std::fabs(s1_p) < std::fabs(s1_s2))
            {
                crossing = s1_s2 < 0 ? -2 : 2;
            }
            else
            {
                const Float64 s1_p_anti = longitudeDistanceSigned(s1_lon, p_lon + 180.0);
                if (Math::sign(s1_p_anti) == Math::sign(s1_s2) && std::fabs(s1_p_anti) < std::fabs(s1_s2))
                {
                    crossing = s1_s2 < 0 ? -2 : 2;
                    is_anti = true;
                }
                else
                    return true;
            }
        }

        if (is_anti)
        {
            /// The segment is on the other side of the globe, where it goes in the opposite direction
            /// relative to the point.
            count_anti -= crossing;
            return true;
        }

        int side;
        if (crossing == 1 || crossing == -1)
        {
            /// The end of the segment is on the meridian of the point, to the north or to the south of it.
            /// As in the plane, the side is not taken from the great circle of the segment, which can pass
            /// on the other side of the point when the longitudes are equal only within the tolerance,
            /// but from the great circle that leaves the end of the segment in the direction of the segment (east or west).
            const Vertex & end = eq1 ? s1 : s2;
            if (Math::equals(p_lat, end.lat))
                side = 0;
            else
                side = side_of_point.applyOnParallel(end.lon, normalizeLongitude(crossing > 0 ? end.lon + 1.0 : end.lon - 1.0), end.lat);
        }
        else if (!s_antipodal)
        {
            side = side_of_point.apply(s1.lon, s1.lat, s2.lon, s2.lat);
        }
        else
        {
            /// A segment through a pole: every point to the east of it is on the right if it goes through
            /// the north pole and on the left if it goes through the south pole.
            side = (crossing > 0 ? 1 : -1) * (180.0 - s1.lat - s2.lat <= 180.0 ? -1 : 1);
        }

        if (side == 0)
            return false;

        if (side * crossing > 0)
            count += crossing;
        raw_count += crossing;
        return true;
    }

    int result() const
    {
        /// The ring passes both the meridian of the point and the opposite one: it goes around the globe, around a pole.
        /// If it goes to the east on this side, it is taken as a ring around the south pole: every segment
        /// on the other side of the globe winds around the point. Otherwise (around the north pole) none of them does.
        if (raw_count > 0 && count_anti != 0)
            return (count + count_anti) == 0 ? -1 : 1;
        return count == 0 ? -1 : 1;
    }

private:
    const Float64 p_lon;
    const Float64 p_lat;
    /// The opposite meridian.
    const Float64 anti_p_lon;

    SphericalSideOfPoint side_of_point;

    /// The windings of the segments that pass the meridian of the point on the appropriate side.
    int count = 0;
    /// All passes of the meridian of the point.
    int raw_count = 0;
    /// All passes of the opposite meridian.
    int count_anti = 0;
};


/// The position of the point relative to the ring: 1 inside, 0 on the boundary, -1 outside.
template <typename CS>
inline int pointInRing(const Point & point, PointsView ring)
{
    if (ring.size() < min_ring_size)
        return -1;

    Winding<CS> winding(point);
    auto previous = winding.vertex(ring[0]);
    for (size_t i = 1; i < ring.size(); ++i)
    {
        const auto current = winding.vertex(ring[i]);
        if (!winding.apply(previous, current))
            return 0;
        previous = current;
    }
    return winding.result();
}

/// The same for a polygon: `rings[0]` is the exterior ring, the others are the interior rings (holes).
/// The holes are examined only for a point strictly inside the exterior ring, and the first hole
/// that has the point inside or on its boundary decides.
template <typename CS>
inline int pointInPolygon(const Point & point, std::span<const Part> rings)
{
    if (rings.empty())
        return -1;

    const int code = pointInRing<CS>(point, rings[0].points());
    if (code == 1)
    {
        for (size_t i = 1; i < rings.size(); ++i)
        {
            const int interior_code = pointInRing<CS>(point, rings[i].points());
            if (interior_code != -1)
                return -interior_code;
        }
    }
    return code;
}

/// The same for a multi-polygon: the parts are the rings of all polygons in order, `starts_polygon` marks
/// the exterior ring of every polygon. The first polygon that has the point inside or on its boundary decides:
/// if polygons overlap, a point on the boundary of one polygon and inside a later one is on the boundary.
template <typename CS>
inline int pointInMultiPolygon(const Point & point, std::span<const Part> parts)
{
    size_t begin = 0;
    while (begin < parts.size())
    {
        size_t end = begin + 1;
        while (end < parts.size() && !parts[end].starts_polygon)
            ++end;

        const int code = pointInPolygon<CS>(point, parts.subspan(begin, end - begin));
        if (code >= 0)
            return code;

        begin = end;
    }
    return -1;
}

}


/// The point-to-point and point-to-segment distances.
///
/// Boost.Geometry compares "comparable" distances (monotonic functions of the distance that are cheaper to calculate)
/// and converts only the chosen one to the distance: `fromComparable`. Every function does the same operations
/// in the same order as the corresponding strategy of Boost.Geometry.
template <typename CS>
struct DistanceStrategy;

template <>
struct DistanceStrategy<Cartesian>
{
    using Vertex = Point;

    /// What is calculated once for a segment: its direction and the square of its length.
    struct Segment
    {
        Float64 vx;
        Float64 vy;
        Float64 c2;
    };

    static Vertex vertex(const Point & point) { return point; }
    static const Point & point(const Vertex & vertex) { return vertex; }

    static Segment segment(const Vertex & s1, const Vertex & s2)
    {
        Segment res;
        res.vx = s2.x - s1.x;
        res.vy = s2.y - s1.y;
        res.c2 = res.vx * res.vx + res.vy * res.vy;
        return res;
    }

    /// The square of the distance.
    static Float64 comparable(const Vertex & p1, const Vertex & p2)
    {
        const Float64 dy = p1.y - p2.y;
        const Float64 dx = p1.x - p2.x;
        return dy * dy + dx * dx;
    }

    /// The square of the distance from `p` to its projection to the segment, or to the nearest end of the segment.
    static Float64 comparable(const Vertex & p, const Vertex & s1, const Vertex & s2, const Segment & seg)
    {
        const Float64 wx = p.x - s1.x;
        const Float64 wy = p.y - s1.y;

        const Float64 c1 = wx * seg.vx + wy * seg.vy;
        if (c1 <= 0)
            return comparable(p, s1);
        if (seg.c2 <= c1)
            return comparable(p, s2);

        const Float64 b = c1 / seg.c2;
        const Point projected(s1.x + seg.vx * b, s1.y + seg.vy * b);
        return comparable(p, projected);
    }

    /// Nothing is shared between the distances from a point to the segments that have a common end.
    struct Link {};
    static Link link(const Vertex &, const Vertex &) { return {}; }
    static Float64 comparable(const Vertex & p, const Vertex & s1, const Vertex & s2, const Segment & seg, const Link &, const Link &)
    {
        return comparable(p, s1, s2, seg);
    }

    /// The square root is rounded correctly, so it is monotonic: a greater comparable distance cannot give a smaller distance.
    static constexpr bool from_comparable_is_monotonic = true;
    static Float64 fromComparable(Float64 value) { return std::sqrt(value); }
};

template <>
struct DistanceStrategy<Spherical>
{
    static constexpr Float64 pi = 3.14159265358979323846;
    static constexpr Float64 degrees_to_radians = pi / 180.0;

    /// A point with what is calculated once for it: the coordinates in radians, the sine and the cosine of the latitude.
    struct Vertex
    {
        Point point;
        Float64 lon;
        Float64 lat;
        Float64 sin_lat;
        Float64 cos_lat;
    };

    /// What is calculated once for a segment: the comparable distance between its ends,
    /// the azimuth from the first end to the second one and from the second end to the first one.
    struct Segment
    {
        Float64 d3;
        Float64 crs_ab;
        Float64 crs_ba;
        bool degenerate;
    };

    static Vertex vertex(const Point & point)
    {
        Vertex res;
        res.point = point;
        res.lon = point.x * degrees_to_radians;
        res.lat = point.y * degrees_to_radians;
        res.sin_lat = std::sin(res.lat);
        res.cos_lat = std::cos(res.lat);
        return res;
    }

    static const Point & point(const Vertex & vertex) { return vertex.point; }

    static Float64 haversine(Float64 angle)
    {
        const Float64 sine = std::sin(0.5 * angle);
        return sine * sine;
    }

    /// The haversine of the angle between the points.
    static Float64 comparable(const Vertex & p1, const Vertex & p2)
    {
        return haversine(p2.lat - p1.lat) + p1.cos_lat * p2.cos_lat * haversine(p2.lon - p1.lon);
    }

    static Float64 azimuth(const Vertex & from, const Vertex & to)
    {
        const Float64 dlon = to.lon - from.lon;
        const Float64 cos_dlon = std::cos(dlon);
        const Float64 sin_dlon = std::sin(dlon);
        const Float64 y = sin_dlon * to.cos_lat;
        const Float64 x = from.cos_lat * to.sin_lat - from.sin_lat * to.cos_lat * cos_dlon;
        return std::atan2(y, x);
    }

    static Segment segment(const Vertex & s1, const Vertex & s2)
    {
        Segment res;
        res.d3 = comparable(s1, s2);
        res.degenerate = Math::equals(res.d3, 0.0);
        res.crs_ab = 0;
        res.crs_ba = 0;
        if (!res.degenerate)
        {
            const Float64 dlon = s2.lon - s1.lon;
            const Float64 cos_dlon = std::cos(dlon);
            const Float64 sin_dlon = std::sin(dlon);
            {
                const Float64 y = sin_dlon * s2.cos_lat;
                const Float64 x = s1.cos_lat * s2.sin_lat - s1.sin_lat * s2.cos_lat * cos_dlon;
                res.crs_ab = std::atan2(y, x);
            }
            {
                const Float64 y = sin_dlon * s1.cos_lat;
                const Float64 x = s2.sin_lat * s1.cos_lat * cos_dlon - s2.cos_lat * s1.sin_lat;
                res.crs_ba = std::atan2(y, x) - pi;
            }
        }
        return res;
    }

    /// The comparable distance and the azimuth from an end of a segment to a point.
    struct Leg
    {
        Float64 distance;
        Float64 azimuth;
    };

    static Leg leg(const Vertex & from, const Vertex & to)
    {
        return Leg{comparable(from, to), azimuth(from, to)};
    }

    /// The comparable cross-track distance from a point to a segment, given the legs from both ends of the segment to the point.
    static Float64 comparable(const Leg & leg1, const Leg & leg2, const Segment & seg)
    {
        const Float64 d1 = leg1.distance;
        if (seg.degenerate)
            return d1;
        const Float64 d2 = leg2.distance;

        /// The point projects to the segment if it is ahead of the first end and behind the second one.
        /// The second is looked at only if the first holds: it changes nothing but saves a cosine.
        const Float64 d_crs1 = leg1.azimuth - seg.crs_ab;
        const Float64 projection1 = std::cos(d_crs1) * d1 / seg.d3;
        if (projection1 > 0.0)
        {
            const Float64 d_crs2 = leg2.azimuth - seg.crs_ba;
            const Float64 projection2 = std::cos(d_crs2) * d2 / seg.d3;
            if (projection2 > 0.0)
            {
                const Float64 sin_d_crs1 = std::sin(d_crs1);
                const Float64 d1_x_sin = d1 * sin_d_crs1;
                const Float64 d = d1_x_sin * (sin_d_crs1 - d1_x_sin);
                return d / (0.5 + std::sqrt(0.25 - d));
            }
        }
        return std::min(d1, d2);
    }

    static Float64 comparable(const Vertex & p, const Vertex & s1, const Vertex & s2, const Segment & seg)
    {
        if (seg.degenerate)
            return comparable(s1, p);
        return comparable(leg(s1, p), leg(s2, p), seg);
    }

    /// The leg from an end of a segment to a point is shared by the distances from the point to both segments with this end.
    using Link = Leg;
    static Link link(const Vertex & from, const Vertex & to) { return leg(from, to); }
    static Float64 comparable(const Vertex &, const Vertex &, const Vertex &, const Segment & seg, const Link & link1, const Link & link2)
    {
        return comparable(link1, link2, seg);
    }

    /// Nothing is known about the monotonicity of the arc sine of the math library.
    static constexpr bool from_comparable_is_monotonic = false;
    static Float64 fromComparable(Float64 value) { return 2.0 * std::asin(std::sqrt(value)); }
};


/// The test whether two segments intersect, with what can be calculated once for a point and for a segment.
template <typename CS>
struct IntersectionTest;

template <>
struct IntersectionTest<Cartesian>
{
    struct PreparedPoint {};
    struct Prepared {};

    static PreparedPoint preparePoint(const Point &) { return {}; }
    static Prepared prepare(const PreparedPoint &, const PreparedPoint &) { return {}; }

    static bool intersect(const Point & a1, const Point & a2, const Prepared &, const Point & b1, const Point & b2, const Prepared &)
    {
        return SegmentIntersects::segmentsIntersect<Cartesian>(a1, a2, b1, b2);
    }
};

template <>
struct IntersectionTest<Spherical>
{
    using PreparedPoint = SegmentIntersects::SphericalPoint;
    using Prepared = SegmentIntersects::SphericalSegment;

    static PreparedPoint preparePoint(const Point & point) { return PreparedPoint(point); }
    static Prepared prepare(const PreparedPoint & p1, const PreparedPoint & p2) { return Prepared(p1, p2); }

    static bool intersect(const Point &, const Point &, const Prepared & a, const Point &, const Point &, const Prepared & b)
    {
        return SegmentIntersects::segmentsIntersect(a, b);
    }
};


/// The points and the segments of a geometry, in the order of the iterators of Boost.Geometry.

size_t pointCount(std::span<const Part> parts)
{
    size_t res = 0;
    for (const Part & part : parts)
        res += part.size;
    return res;
}

/// A part of one point has no segments here, although the iteration over the segments gives one (of zero length) for it.
size_t segmentCount(std::span<const Part> parts)
{
    size_t res = 0;
    for (const Part & part : parts)
        res += part.size <= 1 ? 0 : part.size - 1;
    return res;
}

size_t iteratedSegmentCount(std::span<const Part> parts)
{
    size_t res = 0;
    for (const Part & part : parts)
        res += part.size <= 1 ? part.size : part.size - 1;
    return res;
}

const Point & firstPoint(std::span<const Part> parts)
{
    for (const Part & part : parts)
        if (part.size)
            return part.data[0];
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Geometry has no points");
}

/// Calls `f(vertex)` for every point; stops if it returns false.
template <typename CS, typename F>
bool forEachPoint(std::span<const Part> parts, F && f)
{
    using Strategy = DistanceStrategy<CS>;
    for (const Part & part : parts)
        for (size_t i = 0; i < part.size; ++i)
            if (!f(Strategy::vertex(part.data[i])))
                return false;
    return true;
}

/// Calls `f(vertex1, vertex2, continues)` for every segment; stops if it returns false.
/// `continues`: the segment starts where the previous one ended.
/// A part of one point gives a segment of zero length.
template <typename CS, typename F>
bool forEachSegment(std::span<const Part> parts, F && f)
{
    using Strategy = DistanceStrategy<CS>;
    for (const Part & part : parts)
    {
        if (part.size == 0)
            continue;

        typename Strategy::Vertex previous = Strategy::vertex(part.data[0]);
        if (part.size == 1)
        {
            if (!f(previous, previous, false))
                return false;
            continue;
        }

        for (size_t i = 1; i < part.size; ++i)
        {
            typename Strategy::Vertex current = Strategy::vertex(part.data[i]);
            if (!f(previous, current, i > 1))
                return false;
            previous = current;
        }
    }
    return true;
}


/// The distance from a point to a line or a ring: to the nearest of its segments.
template <typename CS>
Float64 pointToRange(const typename DistanceStrategy<CS>::Vertex & point, PointsView range)
{
    using Strategy = DistanceStrategy<CS>;
    using Vertex = typename Strategy::Vertex;

    if (range.empty())
        return 0;

    Vertex previous = Strategy::vertex(range[0]);
    if (range.size() == 1)
        return Strategy::fromComparable(Strategy::comparable(point, previous, previous, Strategy::segment(previous, previous)));

    Vertex current = Strategy::vertex(range[1]);
    Float64 min_distance = Strategy::comparable(point, previous, current, Strategy::segment(previous, current));
    for (size_t i = 2; i < range.size(); ++i)
    {
        previous = current;
        current = Strategy::vertex(range[i]);
        const Float64 distance = Strategy::comparable(point, previous, current, Strategy::segment(previous, current));
        if (distance == 0.0)
        {
            min_distance = distance;
            break;
        }
        if (distance < min_distance)
            min_distance = distance;
    }
    return Strategy::fromComparable(min_distance);
}

/// The comparable distance from a point to the nearest segment of a geometry.
/// The search stops at a segment (other than the first one) whose comparable distance is zero within the tolerance,
/// so the result is not always the minimum.
template <typename CS>
Float64 comparablePointToSegments(const typename DistanceStrategy<CS>::Vertex & point, std::span<const Part> parts)
{
    using Strategy = DistanceStrategy<CS>;
    using Vertex = typename Strategy::Vertex;

    bool first = true;
    Float64 min_distance = 0;
    forEachSegment<CS>(parts, [&](const Vertex & s1, const Vertex & s2, bool)
    {
        const Float64 distance = Strategy::comparable(point, s1, s2, Strategy::segment(s1, s2));
        if (first)
        {
            min_distance = distance;
            first = false;
            return true;
        }
        if (Math::equals(distance, 0.0))
        {
            min_distance = distance;
            return false;
        }
        if (distance < min_distance)
            min_distance = distance;
        return true;
    });
    return min_distance;
}

/// The comparable distance from a point to the nearest point of a multi-point, with the same rule of stopping.
template <typename CS>
Float64 comparablePointToPoints(const typename DistanceStrategy<CS>::Vertex & point, std::span<const Part> parts)
{
    using Strategy = DistanceStrategy<CS>;
    using Vertex = typename Strategy::Vertex;

    bool first = true;
    Float64 min_distance = 0;
    forEachPoint<CS>(parts, [&](const Vertex & other)
    {
        const Float64 distance = Strategy::comparable(point, other);
        if (first)
        {
            min_distance = distance;
            first = false;
            return true;
        }
        if (Math::equals(distance, 0.0))
        {
            min_distance = distance;
            return false;
        }
        if (distance < min_distance)
            min_distance = distance;
        return true;
    });
    return min_distance;
}

/// The rings of one polygon: from `begin` to the next exterior ring.
size_t polygonEnd(std::span<const Part> parts, size_t begin)
{
    size_t end = begin + 1;
    while (end < parts.size() && !parts[end].starts_polygon)
        ++end;
    return end;
}

/// The distance from a point to a geometry.
template <typename CS>
Float64 pointToGeometry(const Point & point, const GeometryView & geometry)
{
    using Strategy = DistanceStrategy<CS>;
    const auto vertex = Strategy::vertex(point);
    const auto & parts = geometry.parts;

    switch (geometry.type)
    {
        case GeometryType::MultiPoint:
            return Strategy::fromComparable(comparablePointToPoints<CS>(vertex, parts));

        case GeometryType::LineString:
            return pointToRange<CS>(vertex, parts.empty() ? PointsView() : parts[0].points());

        case GeometryType::MultiLineString:
            return Strategy::fromComparable(comparablePointToSegments<CS>(vertex, parts));

        case GeometryType::Ring:
        {
            const PointsView ring = parts.empty() ? PointsView() : parts[0].points();
            if (PointInAreal::pointInRing<CS>(point, ring) > 0)
                return 0;
            return pointToRange<CS>(vertex, ring);
        }

        case GeometryType::Polygon:
        {
            /// Outside of the exterior ring: the distance to it. The interior rings are not looked at,
            /// even if the polygon is not valid and they are closer.
            const PointsView exterior = parts.empty() ? PointsView() : parts[0].points();
            if (PointInAreal::pointInRing<CS>(point, exterior) < 0)
                return pointToRange<CS>(vertex, exterior);

            /// Inside of a hole: the distance to the first such hole.
            for (size_t i = 1; i < parts.size(); ++i)
                if (PointInAreal::pointInRing<CS>(point, parts[i].points()) > 0)
                    return pointToRange<CS>(vertex, parts[i].points());
            return 0;
        }

        case GeometryType::MultiPolygon:
            if (PointInAreal::pointInMultiPolygon<CS>(point, parts) >= 0)
                return 0;
            return Strategy::fromComparable(comparablePointToSegments<CS>(vertex, parts));

        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of geometry for the distance");
    }
}

/// A line or a ring has a common point with the segment.
/// A line without points is considered to have one.
template <typename CS>
bool rangeIntersectsSegment(PointsView range, const Point & s1, const Point & s2)
{
    if (range.empty())
        return true;
    if (range.size() == 1)
        return SegmentIntersects::pointIntersectsSegment<CS>(range[0], s1, s2);
    for (size_t i = 0; i + 1 < range.size(); ++i)
        if (SegmentIntersects::segmentsIntersect<CS>(range[i], range[i + 1], s1, s2))
            return true;
    return false;
}

/// The geometry (linear or areal) has a common point with the segment.
template <typename CS>
bool geometryIntersectsSegment(const GeometryView & geometry, const Point & s1, const Point & s2)
{
    const auto & parts = geometry.parts;
    switch (geometry.type)
    {
        case GeometryType::LineString:
            return rangeIntersectsSegment<CS>(parts.empty() ? PointsView() : parts[0].points(), s1, s2);

        case GeometryType::MultiLineString:
            for (const Part & part : parts)
                if (rangeIntersectsSegment<CS>(part.points(), s1, s2))
                    return true;
            return false;

        case GeometryType::Ring:
        {
            const PointsView ring = parts.empty() ? PointsView() : parts[0].points();
            return rangeIntersectsSegment<CS>(ring, s1, s2) || PointInAreal::pointInRing<CS>(s1, ring) >= 0;
        }

        case GeometryType::Polygon:
        case GeometryType::MultiPolygon:
        {
            size_t begin = 0;
            while (begin < parts.size())
            {
                const size_t end = polygonEnd(parts, begin);
                for (size_t i = begin; i < end; ++i)
                    if (rangeIntersectsSegment<CS>(parts[i].points(), s1, s2))
                        return true;
                if (PointInAreal::pointInPolygon<CS>(s1, parts.subspan(begin, end - begin)) >= 0)
                    return true;
                begin = end;
            }
            return false;
        }

        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of geometry for the distance");
    }
}

/// The distance from a segment to a geometry (linear or areal).
template <typename CS>
Float64 segmentToGeometry(const Point & p1, const Point & p2, const GeometryView & geometry)
{
    using Strategy = DistanceStrategy<CS>;
    using Vertex = typename Strategy::Vertex;

    if (geometryIntersectsSegment<CS>(geometry, p1, p2))
        return 0;

    const Vertex s1 = Strategy::vertex(p1);
    const Vertex s2 = Strategy::vertex(p2);
    const auto seg = Strategy::segment(s1, s2);

    /// From the points of the geometry to the segment.
    bool first = true;
    Float64 min_from_points = 0;
    forEachPoint<CS>(geometry.parts, [&](const Vertex & vertex)
    {
        const Float64 distance = Strategy::comparable(vertex, s1, s2, seg);
        if (first || distance < min_from_points)
            min_from_points = distance;
        first = false;
        return true;
    });

    /// From the ends of the segment to the segments of the geometry.
    Float64 min_from_ends = comparablePointToSegments<CS>(s1, geometry.parts);
    const Float64 from_second_end = comparablePointToSegments<CS>(s2, geometry.parts);
    if (from_second_end < min_from_ends)
        min_from_ends = from_second_end;

    return Strategy::fromComparable(min_from_points < min_from_ends ? min_from_points : min_from_ends);
}


/// An element of a geometry: a point (only `a` is used) or a segment, with what is calculated once for it.
/// The elements of one geometry are searched for the nearest one to every element of the other geometry (to a query).
template <typename CS>
struct Element
{
    typename DistanceStrategy<CS>::Vertex a;
    typename DistanceStrategy<CS>::Vertex b;
    typename DistanceStrategy<CS>::Segment seg;
    typename IntersectionTest<CS>::Prepared intersection;
};

/// Calls `f(element, continues)` for every segment of the geometry; stops if it returns false.
template <typename CS, typename F>
bool forEachSegmentElement(std::span<const Part> parts, F && f)
{
    using Strategy = DistanceStrategy<CS>;
    using Vertex = typename Strategy::Vertex;
    using Intersection = IntersectionTest<CS>;

    Element<CS> element;
    typename Intersection::PreparedPoint previous_end{};
    return forEachSegment<CS>(parts, [&](const Vertex & s1, const Vertex & s2, bool continues)
    {
        element.a = s1;
        element.b = s2;
        element.seg = Strategy::segment(s1, s2);

        /// The end of the previous segment is the start of this one.
        const typename Intersection::PreparedPoint start = continues ? previous_end : Intersection::preparePoint(Strategy::point(s1));
        previous_end = Intersection::preparePoint(Strategy::point(s2));
        element.intersection = Intersection::prepare(start, previous_end);

        return f(element, continues);
    });
}

/// The four comparable distances between the ends of two segments and the other segment.
struct EndDistances
{
    /// From the ends of the searched segment to the query segment.
    Float64 from_element[2];
    /// From the ends of the query segment to the searched segment.
    Float64 from_query[2];
};

/// The first minimum of four numbers in this order, found by comparisons with `<` like `std::min_element` does:
/// the order matters if there are NaNs or zeros of different signs among them.
inline Float64 firstMinimum(Float64 d0, Float64 d1, Float64 d2, Float64 d3)
{
    Float64 res = d0;
    if (d1 < res)
        res = d1;
    if (d2 < res)
        res = d2;
    if (d3 < res)
        res = d3;
    return res;
}

/// What is found for a query: the distance to the found element is zero because the segments intersect,
/// or it is made from the comparable distance.
struct Nearest
{
    bool intersects = false;
    Float64 comparable = 0;
};

/// The search of the nearest element. `tree_points`: the elements are points; `query_points`: the queries are points.
///
/// It gives the element that the R-tree of Boost.Geometry (with at most 8 elements in a node, packed) gives
/// for the query "one nearest element". Up to 8 elements are one node: all of them are compared.
/// More elements are put into the same tree as the packing algorithm of Boost.Geometry builds, and the tree is searched
/// in the same order with the same pruning: the bound that it prunes with is not always a lower bound of the distances
/// to the elements of a node, so what is found is not always the nearest element, and it depends on all of this.
template <typename CS, bool tree_points, bool query_points>
class NearestSearch
{
public:
    using Strategy = DistanceStrategy<CS>;
    using Vertex = typename Strategy::Vertex;
    using Link = typename Strategy::Link;
    using ElementType = Element<CS>;
    /// A query is an element of the other geometry.
    using Query = Element<CS>;

    explicit NearestSearch(std::span<const Part> parts)
    {
        if constexpr (tree_points)
        {
            count = pointCount(parts);
            reserve();
            size_t filled = 0;
            forEachPoint<CS>(parts, [&](const Vertex & vertex)
            {
                elements[filled++].a = vertex;
                return true;
            });
        }
        else
        {
            count = iteratedSegmentCount(parts);
            reserve();
            size_t filled = 0;
            forEachSegmentElement<CS>(parts, [&](const ElementType & segment, bool continues)
            {
                ElementType & element = elements[filled];
                element = segment;

                if (count <= max_node_size)
                {
                    /// The ends that consecutive segments share are counted once.
                    if (continues)
                        vertex_a[filled] = vertex_b[filled - 1];
                    else
                    {
                        vertex_a[filled] = static_cast<UInt8>(vertex_count);
                        vertices[vertex_count++] = &element.a;
                    }
                    vertex_b[filled] = static_cast<UInt8>(vertex_count);
                    vertices[vertex_count++] = &element.b;
                }
                else
                {
                    if constexpr (shares_links)
                    {
                        if (continues)
                            tree_vertex_a[filled] = tree_vertex_b[filled - 1];
                        else
                        {
                            tree_vertex_a[filled] = static_cast<UInt32>(tree_vertices.size());
                            tree_vertices.push_back(&element.a);
                        }
                        tree_vertex_b[filled] = static_cast<UInt32>(tree_vertices.size());
                        tree_vertices.push_back(&element.b);
                    }
                }
                ++filled;
                return true;
            });

            if constexpr (shares_links)
            {
                vertex_cache.resize(tree_vertices.size());
                element_cache.resize(tree_vertex_a.size());
            }
        }

        if (count > max_node_size)
            build();
    }

    NearestSearch(const NearestSearch &) = delete;
    NearestSearch & operator=(const NearestSearch &) = delete;

    size_t size() const { return count; }
    const ElementType & front() const { return elements[0]; }

    /// `continues`: the query is a segment that starts where the previous query ended.
    Nearest nearest(const Query & query, bool continues)
    {
        size_t best = 0;
        Float64 best_distance = 0;
        EndDistances best_ends{};

        if (count > max_node_size)
        {
            if constexpr (shares_links)
            {
                /// The ends of the queries are numbered; a query that continues the previous one starts with its second end.
                first_end_id = (continues && has_previous) ? second_end_id : second_end_id + 1;
                second_end_id = first_end_id + 1;
                ++query_id;
                has_previous = true;
            }
            searchTree(query, best, best_distance, best_ends);
        }
        else if constexpr (!tree_points)
            scanSegments(query, continues, best, best_distance, best_ends);
        else
        {
            for (size_t i = 0; i < count; ++i)
            {
                EndDistances ends;
                const Float64 distance = valueDistance(query, i, ends);
                if (i == 0 || distance < best_distance)
                {
                    best = i;
                    best_distance = distance;
                }
            }
        }

        return result(query, elements[best], best_distance, best_ends);
    }

    /** The result for all queries at once, in the plane, without the search for every query.
      *
      * Let `c` be the minimum of the comparable distance over all pairs of a query and an element, and `q` a query of
      * such a pair. No search can find an element at a comparable distance less than `c`, and the square root is
      * monotonic, so no query gives a distance less than `sqrt(c)`. If the search for `q` alone finds an element
      * at the comparable distance `c`, then the result of all searches is exactly `sqrt(c)`, whatever the other
      * searches find. Otherwise (or if `sqrt(c)` is zero within the tolerance, or segments intersect) nothing is concluded:
      * the caller does the search for every query.
      *
      * The minimum is searched in the pairs of the nodes of the tree and of the runs of consecutive queries, skipping
      * the pairs whose boxes are farther apart than the minimum found so far. The bound for a pair of boxes is less than
      * every comparable distance between their contents as it is calculated in floating point: the nearest point of
      * a segment is calculated within a few units of the last place of the largest coordinate from the box of the segment,
      * and the gaps between the boxes are decreased by more than that. A pair of boxes whose segments can intersect
      * (within the tolerance of that test, see `boxesCanIntersect`) is never skipped.
      */
    bool closestPairDistance(std::span<const Part> query_parts, Float64 & result)
    {
        if constexpr (!std::is_same_v<CS, Cartesian>)
            return false;
        else
        {
            if (count <= max_node_size)
                return false;

            const size_t query_count = query_points ? pointCount(query_parts) : iteratedSegmentCount(query_parts);
            if (query_count < min_queries_for_closest_pair)
                return false;

            Vector<ElementType> queries(query_count);
            {
                size_t filled = 0;
                if constexpr (query_points)
                {
                    forEachPoint<CS>(query_parts, [&](const Vertex & vertex)
                    {
                        queries[filled].a = vertex;
                        queries[filled].b = vertex;
                        ++filled;
                        return true;
                    });
                }
                else
                {
                    forEachSegmentElement<CS>(query_parts, [&](const ElementType & segment, bool)
                    {
                        queries[filled++] = segment;
                        return true;
                    });
                }
            }

            /// The largest coordinate. The arithmetic must not overflow, or the reasoning above does not hold.
            Float64 max_abs = 0;
            auto account = [&](const Point & point)
            {
                max_abs = std::max(max_abs, std::max(std::fabs(point.x), std::fabs(point.y)));
            };
            for (size_t i = 0; i < count; ++i)
            {
                account(elements[i].a);
                if constexpr (!tree_points)
                    account(elements[i].b);
            }
            for (size_t i = 0; i < query_count; ++i)
            {
                account(queries[i].a);
                account(queries[i].b);
            }
            if (!(max_abs < 1e150))
                return false;

            ClosestPair state;
            state.queries = queries.data();
            state.margin = 32 * std::numeric_limits<Float64>::epsilon() * std::max(1.0, max_abs);
            state.ranges.reserve(query_count / 2 + 2);
            buildRanges(state, 0, static_cast<UInt32>(query_count));

            /// The root is an internal node: its box is the box of the boxes of its children.
            const Node & root_node = nodes[root];
            Box root_box = children[root_node.begin].box;
            for (UInt32 i = root_node.begin + 1; i < root_node.end; ++i)
                extendBox(root_box, children[i].box);

            visitPair(state, root, leafs_level, root_box, 0);
            if (state.failed || !(state.best < std::numeric_limits<Float64>::infinity()))
                return false;

            const ElementType & query = queries[state.best_query];
            const Nearest found = nearest(query, false);
            if (found.intersects || !(found.comparable == state.best))
                return false;

            const Float64 distance = Strategy::fromComparable(state.best);
            if (Math::equals(distance, 0.0))
                return false;

            result = distance;
            return true;
        }
    }

private:
    static constexpr size_t min_queries_for_closest_pair = 16;

    /// A run of consecutive queries with its box; it is divided into two halves, unless it is short.
    struct QueryRange
    {
        Box box;
        UInt32 begin;
        UInt32 end;
        UInt32 left = 0;
        UInt32 right = 0;
    };

    struct ClosestPair
    {
        const ElementType * queries = nullptr;
        Vector<QueryRange> ranges;
        Float64 margin = 0;
        Float64 best = std::numeric_limits<Float64>::infinity();
        size_t best_query = 0;
        bool failed = false;
    };

    static void extendBox(Box & box, const Box & other)
    {
        box.min_corner.x = std::min(box.min_corner.x, other.min_corner.x);
        box.min_corner.y = std::min(box.min_corner.y, other.min_corner.y);
        box.max_corner.x = std::max(box.max_corner.x, other.max_corner.x);
        box.max_corner.y = std::max(box.max_corner.y, other.max_corner.y);
    }

    static Box boxOf(const ElementType & element)
    {
        Box box;
        box.min_corner = Point(std::min(element.a.x, element.b.x), std::min(element.a.y, element.b.y));
        box.max_corner = Point(std::max(element.a.x, element.b.x), std::max(element.a.y, element.b.y));
        return box;
    }

    UInt32 buildRanges(ClosestPair & state, UInt32 begin, UInt32 end)
    {
        const UInt32 index = static_cast<UInt32>(state.ranges.size());
        state.ranges.emplace_back();
        state.ranges[index].begin = begin;
        state.ranges[index].end = end;

        if (end - begin <= max_node_size)
        {
            Box box = boxOf(state.queries[begin]);
            for (UInt32 i = begin + 1; i < end; ++i)
                extendBox(box, boxOf(state.queries[i]));
            state.ranges[index].box = box;
        }
        else
        {
            const UInt32 middle = begin + (end - begin) / 2;
            const UInt32 left = buildRanges(state, begin, middle);
            const UInt32 right = buildRanges(state, middle, end);
            Box box = state.ranges[left].box;
            extendBox(box, state.ranges[right].box);
            state.ranges[index].box = box;
            state.ranges[index].left = left;
            state.ranges[index].right = right;
        }
        return index;
    }

    /// Less than the comparable distance between a point or a segment in one box and a point or a segment in the other.
    static Float64 boxesBound(const Box & box1, const Box & box2, Float64 margin)
    {
        Float64 gap_x = std::max(box1.min_corner.x - box2.max_corner.x, box2.min_corner.x - box1.max_corner.x) - margin;
        Float64 gap_y = std::max(box1.min_corner.y - box2.max_corner.y, box2.min_corner.y - box1.max_corner.y) - margin;
        if (!(gap_x > 0))
            gap_x = 0;
        if (!(gap_y > 0))
            gap_y = 0;
        return (gap_x * gap_x + gap_y * gap_y) * (1 - 1e-12);
    }

    /// Nothing in the boxes can be nearer than the nearest pair found so far, and no segments in them can intersect.
    static bool canSkip(const ClosestPair & state, const Box & box1, const Box & box2)
    {
        return boxesBound(box1, box2, state.margin) > state.best && !SegmentIntersects::boxesCanIntersect(box1, box2);
    }

    void evaluatePair(ClosestPair & state, UInt32 query_index, const ElementType & element)
    {
        const ElementType & query = state.queries[query_index];
        Float64 value;
        if constexpr (tree_points && query_points)
            value = Strategy::comparable(query.a, element.a);
        else if constexpr (tree_points)
            value = Strategy::comparable(element.a, query.a, query.b, query.seg);
        else
        {
            EndDistances ends;
            calculateEnds(query, element, ends);
            value = firstMinimum(ends.from_element[0], ends.from_element[1], ends.from_query[0], ends.from_query[1]);
            if (segmentsIntersect(query, element) || segmentsIntersect(element, query))
                state.failed = true;
        }

        if (!(value > 0))
            state.failed = true;
        else if (value < state.best)
        {
            state.best = value;
            state.best_query = query_index;
        }
    }

    void visitPair(ClosestPair & state, UInt32 node_index, size_t reverse_level, const Box & node_box, UInt32 range_index)
    {
        if (state.failed)
            return;

        const Node & node = nodes[node_index];
        const QueryRange & range = state.ranges[range_index];
        if (canSkip(state, node_box, range.box))
            return;

        const bool range_is_leaf = range.left == 0;
        if (reverse_level == 0 && range_is_leaf)
        {
            for (UInt32 j = range.begin; j < range.end; ++j)
                for (UInt32 i = node.begin; i < node.end && !state.failed; ++i)
                    evaluatePair(state, j, elements[values[i]]);
            return;
        }

        /// Divide the side that has more in it.
        size_t node_size = max_node_size;
        for (size_t level = 0; level < reverse_level; ++level)
            node_size *= max_node_size;

        if (reverse_level > 0 && (range_is_leaf || node_size >= range.end - range.begin))
        {
            /// The children in the order of the bounds.
            struct Candidate
            {
                Float64 bound;
                UInt32 child;
            };
            Candidate candidates[max_node_size];
            size_t candidate_count = 0;
            for (UInt32 i = node.begin; i < node.end; ++i)
            {
                const Float64 bound = boxesBound(children[i].box, range.box, state.margin);
                size_t position = candidate_count++;
                while (position > 0 && candidates[position - 1].bound > bound)
                {
                    candidates[position] = candidates[position - 1];
                    --position;
                }
                candidates[position] = Candidate{bound, i};
            }
            for (size_t k = 0; k < candidate_count; ++k)
                visitPair(state, children[candidates[k].child].node, reverse_level - 1, children[candidates[k].child].box, range_index);
        }
        else
        {
            const UInt32 left = range.left;
            const UInt32 right = range.right;
            const Float64 bound_left = boxesBound(node_box, state.ranges[left].box, state.margin);
            const Float64 bound_right = boxesBound(node_box, state.ranges[right].box, state.margin);
            if (bound_left <= bound_right)
            {
                visitPair(state, node_index, reverse_level, node_box, left);
                visitPair(state, node_index, reverse_level, node_box, right);
            }
            else
            {
                visitPair(state, node_index, reverse_level, node_box, right);
                visitPair(state, node_index, reverse_level, node_box, left);
            }
        }
    }

private:
    static constexpr size_t max_node_size = 8;
    static constexpr size_t min_node_size = 2;

    struct Entry
    {
        Point centroid;
        UInt32 index;
    };

    struct Child
    {
        Box box;
        UInt32 node;
    };

    struct Node
    {
        /// The children of an internal node are `children[begin .. end)`, the values of a leaf are `values[begin .. end)`.
        UInt32 begin;
        UInt32 end;
    };

    struct Waiting
    {
        Float64 distance;
        size_t reverse_level;
        UInt32 node;
    };

    struct WaitingCompare
    {
        bool operator()(const Waiting & w1, const Waiting & w2) const
        {
            return w1.distance > w2.distance || (w1.distance == w2.distance && w1.reverse_level > w2.reverse_level);
        }
    };

    struct SubtreeCounts
    {
        size_t max_count;
        size_t min_count;
    };

    struct Packets
    {
        Child children[max_node_size];
        size_t size = 0;
        Box box;
    };

    void reserve()
    {
        if (count > max_node_size)
        {
            storage.resize(count);
            elements = storage.data();
            if constexpr (shares_links)
            {
                tree_vertex_a.resize(count);
                tree_vertex_b.resize(count);
                tree_vertices.reserve(2 * count);
            }
        }
        else
            elements = local;
    }

    /// The order of the segments matters: the test is not symmetric in rare cases.
    static bool segmentsIntersect(const ElementType & first, const ElementType & second)
    {
        return IntersectionTest<CS>::intersect(
            Strategy::point(first.a), Strategy::point(first.b), first.intersection,
            Strategy::point(second.a), Strategy::point(second.b), second.intersection);
    }

    static void calculateEnds(const Query & query, const ElementType & element, EndDistances & ends)
    {
        ends.from_element[0] = Strategy::comparable(element.a, query.a, query.b, query.seg);
        ends.from_element[1] = Strategy::comparable(element.b, query.a, query.b, query.seg);
        ends.from_query[0] = Strategy::comparable(query.a, element.a, element.b, element.seg);
        ends.from_query[1] = Strategy::comparable(query.b, element.a, element.b, element.seg);
    }

    /// The comparable distance between two segments: zero if they intersect,
    /// otherwise the smallest of the distances from the ends of each to the other.
    /// If the latter is zero, it does not matter for the comparisons whether the segments intersect.
    static Float64 segmentsDistance(const Query & query, const ElementType & element, const EndDistances & ends)
    {
        const Float64 distance = firstMinimum(ends.from_element[0], ends.from_element[1], ends.from_query[0], ends.from_query[1]);
        if (distance == 0)
            return distance;
        if (segmentsIntersect(query, element))
            return 0;
        return distance;
    }

    /// The comparable distance between the query and an element, as the search calculates it.
    Float64 valueDistance(const Query & query, size_t index, EndDistances & ends)
    {
        const ElementType & element = elements[index];
        if constexpr (tree_points && query_points)
            return Strategy::comparable(query.a, element.a);
        else if constexpr (tree_points)
            return Strategy::comparable(element.a, query.a, query.b, query.seg);
        else
        {
            if constexpr (shares_links)
                calculateEndsShared(query, index, ends);
            else
                calculateEnds(query, element, ends);
            return segmentsDistance(query, element, ends);
        }
    }

    /// The same as `calculateEnds`, for the elements of the tree. The links between an end of a query and an end of
    /// an element are kept for the two last ends of queries, so they are calculated once for the two elements that share
    /// the end and for the two consecutive queries that share the end; the distances that are made only of them, too.
    /// Each of them is the same function of the same arguments as in `calculateEnds`.
    void calculateEndsShared(const Query & query, size_t index, EndDistances & ends)
    {
        ends.from_element[0] = fromVertex(query, tree_vertex_a[index]);
        ends.from_element[1] = fromVertex(query, tree_vertex_b[index]);
        ends.from_query[0] = fromQueryEnd(query.a, first_end_id, index);
        ends.from_query[1] = fromQueryEnd(query.b, second_end_id, index);
    }

    /// The link from an end of an element to an end of a query.
    const Link & linkTo(UInt32 vertex, const Vertex & end, UInt32 end_id)
    {
        LinkSlot & slot = vertex_cache[vertex].slots[end_id & 1];
        if (slot.to_id != end_id)
        {
            slot.to = Strategy::link(*tree_vertices[vertex], end);
            slot.to_id = end_id;
        }
        return slot.to;
    }

    /// The link from an end of a query to an end of an element.
    const Link & linkFrom(UInt32 vertex, const Vertex & end, UInt32 end_id)
    {
        LinkSlot & slot = vertex_cache[vertex].slots[end_id & 1];
        if (slot.from_id != end_id)
        {
            slot.from = Strategy::link(end, *tree_vertices[vertex]);
            slot.from_id = end_id;
        }
        return slot.from;
    }

    /// The comparable distance from an end of an element to the query segment.
    Float64 fromVertex(const Query & query, UInt32 vertex)
    {
        VertexCache & cache = vertex_cache[vertex];
        if (cache.value_id != query_id)
        {
            const Link & link1 = linkFrom(vertex, query.a, first_end_id);
            const Link & link2 = linkFrom(vertex, query.b, second_end_id);
            cache.value = Strategy::comparable(*tree_vertices[vertex], query.a, query.b, query.seg, link1, link2);
            cache.value_id = query_id;
        }
        return cache.value;
    }

    /// The comparable distance from an end of a query to an element.
    Float64 fromQueryEnd(const Vertex & end, UInt32 end_id, size_t index)
    {
        ElementCache & cache = element_cache[index];
        const size_t slot = end_id & 1;
        if (cache.ids[slot] != end_id)
        {
            const ElementType & element = elements[index];
            const Link & link1 = linkTo(tree_vertex_a[index], end, end_id);
            const Link & link2 = linkTo(tree_vertex_b[index], end, end_id);
            cache.values[slot] = Strategy::comparable(end, element.a, element.b, element.seg, link1, link2);
            cache.ids[slot] = end_id;
        }
        return cache.values[slot];
    }

    /// The distance between the found element and the query: it is calculated anew, with the element as the first argument.
    static Nearest result(const Query & query, const ElementType & element, Float64 value_distance, const EndDistances & ends)
    {
        if constexpr (tree_points && query_points)
            return Nearest{false, Strategy::comparable(element.a, query.a)};
        else if constexpr (tree_points)
            return Nearest{false, value_distance};
        else
        {
            /// The same four numbers in the other order.
            const Float64 distance = firstMinimum(ends.from_query[0], ends.from_query[1], ends.from_element[0], ends.from_element[1]);
            /// A positive zero gives the same result as intersecting segments do.
            if (distance == 0 && !std::signbit(distance))
                return Nearest{false, distance};
            /// The segments are tested for intersection again, in the other order.
            if (segmentsIntersect(element, query))
                return Nearest{true, 0};
            return Nearest{false, distance};
        }
    }

    /// All elements are segments of one node. The distances from an end of a query segment to the elements, and from
    /// the ends of the elements to the query segment, are calculated once for the segments that share the end:
    /// each of them is the same function of the same arguments as without sharing.
    void scanSegments(const Query & query, bool continues, size_t & best, Float64 & best_distance, EndDistances & best_ends)
    {
        if (!(continues && has_previous))
        {
            Link to_first_end[2 * max_node_size];
            for (size_t v = 0; v < vertex_count; ++v)
            {
                to_first_end[v] = Strategy::link(*vertices[v], query.a);
                previous_links[v] = Strategy::link(query.a, *vertices[v]);
            }
            for (size_t i = 0; i < count; ++i)
                previous_from_query[i] = Strategy::comparable(
                    query.a, elements[i].a, elements[i].b, elements[i].seg, to_first_end[vertex_a[i]], to_first_end[vertex_b[i]]);
        }

        Link to_second_end[2 * max_node_size];
        Link links[2 * max_node_size];
        for (size_t v = 0; v < vertex_count; ++v)
        {
            to_second_end[v] = Strategy::link(*vertices[v], query.b);
            links[v] = Strategy::link(query.b, *vertices[v]);
        }

        Float64 from_query[max_node_size];
        for (size_t i = 0; i < count; ++i)
            from_query[i] = Strategy::comparable(
                query.b, elements[i].a, elements[i].b, elements[i].seg, to_second_end[vertex_a[i]], to_second_end[vertex_b[i]]);

        Float64 from_vertex[2 * max_node_size];
        for (size_t v = 0; v < vertex_count; ++v)
            from_vertex[v] = Strategy::comparable(*vertices[v], query.a, query.b, query.seg, previous_links[v], links[v]);

        for (size_t i = 0; i < count; ++i)
        {
            EndDistances ends;
            ends.from_element[0] = from_vertex[vertex_a[i]];
            ends.from_element[1] = from_vertex[vertex_b[i]];
            ends.from_query[0] = previous_from_query[i];
            ends.from_query[1] = from_query[i];

            const Float64 distance = segmentsDistance(query, elements[i], ends);
            if (i == 0 || distance < best_distance)
            {
                best = i;
                best_distance = distance;
                best_ends = ends;
            }
        }

        for (size_t i = 0; i < count; ++i)
            previous_from_query[i] = from_query[i];
        for (size_t v = 0; v < vertex_count; ++v)
            previous_links[v] = links[v];
        has_previous = true;
    }

    /// On the sphere the box of a segment takes trigonometry, and a box is extended with a segment
    /// by extending it with the box of the segment: the boxes of the segments are calculated once.
    static constexpr bool keeps_boxes = !tree_points && std::is_same_v<CS, Spherical>;

    Box elementBounds(size_t index) const
    {
        const ElementType & element = elements[index];
        if constexpr (tree_points)
            return RTreeBounds::Bounds<CS>::ofPoint(Strategy::point(element.a));
        else if constexpr (keeps_boxes)
            return element_boxes[index];
        else
            return RTreeBounds::Bounds<CS>::ofSegment(Strategy::point(element.a), Strategy::point(element.b));
    }

    void expandByElement(Box & box, size_t index) const
    {
        const ElementType & element = elements[index];
        if constexpr (tree_points)
            RTreeBounds::Bounds<CS>::expandByPoint(box, Strategy::point(element.a));
        else if constexpr (keeps_boxes)
            RTreeBounds::Bounds<CS>::expandByBox(box, element_boxes[index]);
        else
            RTreeBounds::Bounds<CS>::expandBySegment(box, Strategy::point(element.a), Strategy::point(element.b));
    }

    Point elementCentroid(const ElementType & element) const
    {
        if constexpr (tree_points)
            return RTreeBounds::Bounds<CS>::centroidOfPoint(Strategy::point(element.a));
        else
            return RTreeBounds::Bounds<CS>::centroidOfSegment(Strategy::point(element.a), Strategy::point(element.b));
    }

    /// What is calculated once for a query to get the distances from it to the boxes of the nodes.
    using BoxQuery = std::conditional_t<query_points, BoxDistance::PointQuery<CS>, BoxDistance::SegmentQuery<CS>>;

    static BoxQuery boxQuery(const Query & query)
    {
        if constexpr (query_points)
            return BoxQuery(Strategy::point(query.a));
        else
            return BoxQuery(Strategy::point(query.a), Strategy::point(query.b));
    }

    /// Builds the same tree as the packing algorithm of the R-tree of Boost.Geometry does: the elements are divided
    /// into halves by the median of the centers of their boxes along the longer side of the box of all elements,
    /// until at most 8 are left in a leaf. `std::nth_element` leaves the elements in the same order as there,
    /// which determines the order of the nodes and of the elements in them, which matters for the search.
    void build()
    {
        if constexpr (keeps_boxes)
        {
            element_boxes.resize(count);
            for (size_t i = 0; i < count; ++i)
                element_boxes[i] = RTreeBounds::Bounds<CS>::ofSegment(Strategy::point(elements[i].a), Strategy::point(elements[i].b));
        }

        /// The box of all elements: it is used only to choose the sides to divide along.
        Vector<Entry> entries(count);
        Box hint_box = elementBounds(0);
        for (size_t i = 0; i < count; ++i)
        {
            if (i)
                expandByElement(hint_box, i);
            entries[i].centroid = elementCentroid(elements[i]);
            entries[i].index = static_cast<UInt32>(i);
        }

        SubtreeCounts counts{1, 1};
        leafs_level = 0;
        for (size_t max_count = max_node_size; max_count < count; max_count *= max_node_size, ++leafs_level)
            counts.max_count = max_count;
        counts.min_count = min_node_size * (counts.max_count / max_node_size);

        values.reserve(count);
        root = buildLevel(entries.data(), entries.data() + count, hint_box, count, counts).node;
        element_boxes = {};
    }

    Child buildLevel(Entry * first, Entry * last, const Box & hint_box, size_t values_count, const SubtreeCounts & counts)
    {
        if (counts.max_count <= 1)
        {
            /// A leaf. Its box is extended with the elements in their order.
            Node node;
            node.begin = static_cast<UInt32>(values.size());
            Box box = elementBounds(first->index);
            values.push_back(first->index);
            for (++first; first != last; ++first)
            {
                expandByElement(box, first->index);
                values.push_back(first->index);
            }
            node.end = static_cast<UInt32>(values.size());
            nodes.push_back(node);
            return Child{box, static_cast<UInt32>(nodes.size() - 1)};
        }

        SubtreeCounts next_counts = counts;
        next_counts.max_count /= max_node_size;
        next_counts.min_count /= max_node_size;

        Packets packets;
        buildPackets(first, last, hint_box, values_count, counts, next_counts, packets);

        Node node;
        node.begin = static_cast<UInt32>(children.size());
        for (size_t i = 0; i < packets.size; ++i)
            children.push_back(packets.children[i]);
        node.end = static_cast<UInt32>(children.size());
        nodes.push_back(node);
        return Child{packets.box, static_cast<UInt32>(nodes.size() - 1)};
    }

    void buildPackets(
        Entry * first, Entry * last, const Box & hint_box, size_t values_count,
        const SubtreeCounts & counts, const SubtreeCounts & next_counts, Packets & packets)
    {
        if (values_count <= counts.max_count)
        {
            Child child = buildLevel(first, last, hint_box, values_count, next_counts);
            if (packets.size == 0)
                packets.box = RTreeBounds::Bounds<CS>::ofBox(child.box);
            else
                RTreeBounds::Bounds<CS>::expandByBox(packets.box, child.box);
            if (packets.size == max_node_size)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many children in a node of the tree");
            packets.children[packets.size++] = child;
            return;
        }

        const size_t median_count = medianCount(values_count, counts);
        Entry * median = first + median_count;

        /// The half boxes are only hints for the choice of the side to divide along on the next levels.
        Box left = hint_box;
        Box right = hint_box;
        const Float64 length_x = hint_box.max_corner.x - hint_box.min_corner.x;
        const Float64 length_y = hint_box.max_corner.y - hint_box.min_corner.y;
        if (length_x < length_y)
        {
            std::nth_element(first, median, last, [](const Entry & e1, const Entry & e2) { return e1.centroid.y < e2.centroid.y; });
            const Float64 center = hint_box.min_corner.y + (hint_box.max_corner.y - hint_box.min_corner.y) / 2;
            left.max_corner.y = center;
            right.min_corner.y = center;
        }
        else
        {
            std::nth_element(first, median, last, [](const Entry & e1, const Entry & e2) { return e1.centroid.x < e2.centroid.x; });
            const Float64 center = hint_box.min_corner.x + (hint_box.max_corner.x - hint_box.min_corner.x) / 2;
            left.max_corner.x = center;
            right.min_corner.x = center;
        }

        buildPackets(first, median, left, median_count, counts, next_counts, packets);
        buildPackets(median, last, right, values_count - median_count, counts, next_counts, packets);
    }

    /// How many of the elements go to the first half, so that all nodes get from the minimum to the maximum number of them.
    static size_t medianCount(size_t values_count, const SubtreeCounts & counts)
    {
        size_t n = values_count / counts.max_count;
        size_t r = values_count % counts.max_count;
        size_t median_count = (n / 2) * counts.max_count;

        if (r != 0)
        {
            if (counts.min_count <= r)
                median_count = ((n + 1) / 2) * counts.max_count;
            else
            {
                const size_t count_minus_min = values_count - counts.min_count;
                n = count_minus_min / counts.max_count;
                r = count_minus_min % counts.max_count;
                if (r == 0)
                    median_count = ((n + 1) / 2) * counts.max_count;
                else if (n == 0)
                    median_count = r;
                else
                    median_count = ((n + 2) / 2) * counts.max_count;
            }
        }
        return median_count;
    }

    /// The search for one nearest element as the R-tree of Boost.Geometry does it: the nodes wait in a heap ordered by
    /// the comparable distance to their boxes (then by the level: the lower first); a node is skipped if this distance
    /// is not less than the distance to the nearest element found so far. The heap is the one of the standard library,
    /// as there: nodes with equal distances and levels are taken in the order it gives.
    void searchTree(const Query & query, size_t & best, Float64 & best_distance, EndDistances & best_ends)
    {
        waiting.clear();
        bool found = false;
        BoxQuery box_query = boxQuery(query);

        UInt32 node_index = root;
        size_t reverse_level = leafs_level;
        for (;;)
        {
            const Node & node = nodes[node_index];
            if (reverse_level > 0)
            {
                for (UInt32 i = node.begin; i < node.end; ++i)
                {
                    const Float64 node_distance = box_query.comparableDistanceToBox(children[i].box);
                    if (!(found && best_distance <= node_distance))
                    {
                        waiting.push_back(Waiting{node_distance, reverse_level - 1, children[i].node});
                        std::push_heap(waiting.begin(), waiting.end(), WaitingCompare());
                    }
                }
            }
            else
            {
                for (UInt32 i = node.begin; i < node.end; ++i)
                {
                    EndDistances ends;
                    const Float64 distance = valueDistance(query, values[i], ends);
                    if (!found || distance < best_distance)
                    {
                        found = true;
                        best = values[i];
                        best_distance = distance;
                        best_ends = ends;
                    }
                }
            }

            if (waiting.empty() || (found && best_distance <= waiting.front().distance))
                break;

            node_index = waiting.front().node;
            reverse_level = waiting.front().reverse_level;
            std::pop_heap(waiting.begin(), waiting.end(), WaitingCompare());
            waiting.pop_back();
        }
    }

    size_t count = 0;
    ElementType * elements = nullptr;
    ElementType local[max_node_size];
    Vector<ElementType> storage;

    /// For one node of segments: the distinct ends of the segments, and what is kept from the previous query.
    const Vertex * vertices[2 * max_node_size];
    UInt8 vertex_a[max_node_size];
    UInt8 vertex_b[max_node_size];
    size_t vertex_count = 0;
    bool has_previous = false;
    Float64 previous_from_query[max_node_size];
    Link previous_links[2 * max_node_size];

    /// For the tree of segments: the distinct ends of the segments, and what is kept for them from the last queries.
    /// It is worth it only if the links take something to calculate.
    static constexpr bool shares_links = !tree_points && !query_points && !std::is_empty_v<Link>;

    struct LinkSlot
    {
        UInt32 to_id = 0;
        UInt32 from_id = 0;
        Link to;
        Link from;
    };

    struct VertexCache
    {
        /// The links with the ends of queries that have even and odd numbers.
        LinkSlot slots[2];
        UInt32 value_id = 0;
        Float64 value = 0;
    };

    struct ElementCache
    {
        UInt32 ids[2] = {0, 0};
        Float64 values[2] = {0, 0};
    };

    Vector<const Vertex *> tree_vertices;
    Vector<UInt32> tree_vertex_a;
    Vector<UInt32> tree_vertex_b;
    Vector<VertexCache> vertex_cache;
    Vector<ElementCache> element_cache;
    UInt32 query_id = 0;
    UInt32 first_end_id = 0;
    UInt32 second_end_id = 0;

    /// The tree.
    Vector<Box> element_boxes;
    Vector<Node> nodes;
    Vector<Child> children;
    Vector<UInt32> values;
    UInt32 root = 0;
    size_t leafs_level = 0;
    Vector<Waiting> waiting;
};

/// The distance between two geometries: for every element of `query` the nearest element among `tree_parts` is searched,
/// and the smallest of the distances between them is the result; but a distance that is zero within the tolerance
/// is the result at once.
template <typename CS, bool tree_points, bool query_points>
Float64 rangeToGeometry(std::span<const Part> tree_parts, const GeometryView & query)
{
    using Strategy = DistanceStrategy<CS>;
    using Vertex = typename Strategy::Vertex;

    NearestSearch<CS, tree_points, query_points> search(tree_parts);

    if (search.size() == 1)
    {
        if constexpr (tree_points)
            return pointToGeometry<CS>(Strategy::point(search.front().a), query);
        else
            return segmentToGeometry<CS>(Strategy::point(search.front().a), Strategy::point(search.front().b), query);
    }

    /// In the plane, the result is usually known without the search for every query.
    Float64 closest_pair_distance = 0;
    if (search.closestPairDistance(query.parts, closest_pair_distance))
        return closest_pair_distance;

    bool first = true;
    Float64 min_distance = 0;
    /// The comparable distance that `min_distance` was made from.
    Float64 min_comparable = 0;

    auto process = [&](const Nearest & nearest)
    {
        Float64 distance = 0;
        if (!nearest.intersects)
        {
            /// A comparable distance that is not less than the one of the minimum cannot give a smaller distance.
            if (Strategy::from_comparable_is_monotonic && !first && nearest.comparable >= min_comparable)
                return true;
            distance = Strategy::fromComparable(nearest.comparable);
        }

        if (first || distance < min_distance)
        {
            min_distance = distance;
            min_comparable = nearest.comparable;
            first = false;
            if (Math::equals(min_distance, 0.0))
                return false;
        }
        return true;
    };

    if constexpr (query_points)
    {
        Element<CS> element{};
        forEachPoint<CS>(query.parts, [&](const Vertex & q)
        {
            element.a = q;
            return process(search.nearest(element, false));
        });
    }
    else
    {
        forEachSegmentElement<CS>(query.parts, [&](const Element<CS> & element, bool continues)
        {
            return process(search.nearest(element, continues));
        });
    }
    return min_distance;
}

/// The distance between two geometries that consist of segments (lines or rings).
template <typename CS>
Float64 linearToLinear(const GeometryView & geometry1, const GeometryView & geometry2)
{
    if (pointCount(geometry1.parts) == 1)
        return pointToGeometry<CS>(firstPoint(geometry1.parts), geometry2);
    if (pointCount(geometry2.parts) == 1)
        return pointToGeometry<CS>(firstPoint(geometry2.parts), geometry1);

    if (segmentCount(geometry2.parts) < segmentCount(geometry1.parts))
        return rangeToGeometry<CS, false, false>(geometry2.parts, geometry1);
    return rangeToGeometry<CS, false, false>(geometry1.parts, geometry2);
}

/// What is known about a ring to tell at once, for most points outside of it, that they are outside.
template <typename CS>
struct RingBounds;

/// In the plane: the range of `x`. The winding rule looks only at the segments that are not entirely on one side
/// of the vertical line through the point, where the sides are decided with a tolerance. If the `x` of the point is
/// less than the least `x` of the ring and is not equal to it within the tolerance, it is so for every point
/// of the ring (numbers between two numbers that are equal within the tolerance are equal to them within it too).
template <>
struct RingBounds<Cartesian>
{
    static constexpr bool available = true;

    Float64 min_x = std::numeric_limits<Float64>::infinity();
    Float64 max_x = -std::numeric_limits<Float64>::infinity();

    static RingBounds of(PointsView ring)
    {
        RingBounds res;
        for (const Point & point : ring)
        {
            res.min_x = std::min(res.min_x, point.x);
            res.max_x = std::max(res.max_x, point.x);
        }
        return res;
    }

    bool certainlyOutside(const Point & point) const
    {
        return Math::smaller(point.x, min_x) || Math::larger(point.x, max_x);
    }
};

template <>
struct RingBounds<Spherical>
{
    static constexpr bool available = false;

    static RingBounds of(PointsView) { return {}; }
    bool certainlyOutside(const Point &) const { return false; }
};

/// A point of the multi-point is inside the areal geometry or on its boundary.
template <typename CS>
bool anyPointCovered(const GeometryView & multi_point, const GeometryView & areal)
{
    const auto & parts = areal.parts;
    if (parts.empty())
        return false;

    /// The bounds of the exterior rings pay off if there are many points.
    Vector<RingBounds<CS>> bounds;
    if (RingBounds<CS>::available && pointCount(multi_point.parts) >= 8)
    {
        bounds.resize(parts.size());
        for (size_t i = 0; i < parts.size(); ++i)
            if (i == 0 || (areal.type == GeometryType::MultiPolygon && parts[i].starts_polygon))
                bounds[i] = RingBounds<CS>::of(parts[i].points());
    }

    for (const Part & part : multi_point.parts)
    {
        for (size_t i = 0; i < part.size; ++i)
        {
            const Point & point = part.data[i];
            if (areal.type == GeometryType::MultiPolygon)
            {
                /// The first polygon that has the point inside or on its boundary decides.
                size_t begin = 0;
                while (begin < parts.size())
                {
                    const size_t end = polygonEnd(parts, begin);
                    if ((bounds.empty() || !bounds[begin].certainlyOutside(point))
                        && PointInAreal::pointInPolygon<CS>(point, parts.subspan(begin, end - begin)) >= 0)
                        return true;
                    begin = end;
                }
            }
            else
            {
                /// A point outside of the exterior ring is outside of the polygon.
                if (!bounds.empty() && bounds[0].certainlyOutside(point))
                    continue;
                const int position = areal.type == GeometryType::Ring
                    ? PointInAreal::pointInRing<CS>(point, parts[0].points())
                    : PointInAreal::pointInPolygon<CS>(point, parts);
                if (position >= 0)
                    return true;
            }
        }
    }
    return false;
}

bool isEmpty(const GeometryView & geometry)
{
    for (const Part & part : geometry.parts)
        if (part.size)
            return false;
    return true;
}

/// The order in which Boost.Geometry takes two geometries of different types.
int typeOrder(GeometryType type)
{
    switch (type)
    {
        case GeometryType::LineString: return 2;
        case GeometryType::Polygon: return 3;
        case GeometryType::MultiPoint: return 4;
        case GeometryType::MultiLineString: return 5;
        case GeometryType::MultiPolygon: return 6;
        case GeometryType::Ring: return 93;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of geometry for the distance");
    }
}

Dimension dimensionOf(GeometryType type)
{
    switch (type)
    {
        case GeometryType::MultiPoint: return Dimension::Pointlike;
        case GeometryType::LineString:
        case GeometryType::MultiLineString: return Dimension::Linear;
        default: return Dimension::Areal;
    }
}

template <typename CS>
Float64 distanceOfDisjointImpl(const GeometryView & a, const GeometryView & b)
{
    const int order_a = typeOrder(a.type);
    const int order_b = typeOrder(b.type);

    if (isEmpty(a) || isEmpty(b))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot calculate the distance to an empty geometry");

    const GeometryView & first = order_a > order_b ? b : a;
    const GeometryView & second = order_a > order_b ? a : b;

    const Dimension dimension1 = dimensionOf(first.type);
    const Dimension dimension2 = dimensionOf(second.type);

    if (dimension1 == Dimension::Pointlike && dimension2 == Dimension::Pointlike)
    {
        if (pointCount(second.parts) < pointCount(first.parts))
            return rangeToGeometry<CS, true, true>(second.parts, first);
        return rangeToGeometry<CS, true, true>(first.parts, second);
    }

    if (dimension1 == Dimension::Pointlike || dimension2 == Dimension::Pointlike)
    {
        const GeometryView & multi_point = dimension1 == Dimension::Pointlike ? first : second;
        const GeometryView & other = dimension1 == Dimension::Pointlike ? second : first;

        /// A point inside the areal geometry or on its boundary: the distance is zero.
        if (dimensionOf(other.type) == Dimension::Areal && anyPointCovered<CS>(multi_point, other))
            return 0;
        return rangeToGeometry<CS, true, false>(multi_point.parts, other);
    }

    /// A linear geometry goes before an areal one.
    if (dimension1 == Dimension::Areal && dimension2 == Dimension::Linear)
        return linearToLinear<CS>(second, first);
    return linearToLinear<CS>(first, second);
}

}

template <typename CS>
Float64 distanceOfDisjoint(const GeometryView & a, const GeometryView & b)
{
    return distanceOfDisjointImpl<CS>(a, b);
}

template <typename CS>
Float64 distanceBetweenBoundaries(const GeometryView & a, const GeometryView & b)
{
    if (dimensionOf(a.type) != Dimension::Areal || dimensionOf(b.type) != Dimension::Areal)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The distance between boundaries is for areal geometries");
    return distanceOfDisjointImpl<CS>(a, b);
}

template <typename CS>
Float64 distance(const GeometryView & a, const GeometryView & b)
{
    /// Boost.Geometry refuses empty geometries before anything else.
    if (isEmpty(a) || isEmpty(b))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot calculate the distance to an empty geometry");

    if (distanceStartsWithIntersectionTest(a.type, b.type))
    {
        /// The order of the arguments of the test: a linear geometry before an areal one,
        /// two areal geometries in the order of their types.
        const Dimension dimension_a = dimensionOf(a.type);
        const Dimension dimension_b = dimensionOf(b.type);
        const bool swap = dimension_a == dimension_b
            ? typeOrder(a.type) > typeOrder(b.type)
            : dimension_b == Dimension::Linear;

        if (swap ? intersects<CS>(b, a) : intersects<CS>(a, b))
            return 0;
    }

    return distanceOfDisjointImpl<CS>(a, b);
}

template Float64 distance<Cartesian>(const GeometryView & a, const GeometryView & b);
template Float64 distance<Spherical>(const GeometryView & a, const GeometryView & b);
template Float64 distanceOfDisjoint<Cartesian>(const GeometryView & a, const GeometryView & b);
template Float64 distanceOfDisjoint<Spherical>(const GeometryView & a, const GeometryView & b);
template Float64 distanceBetweenBoundaries<Cartesian>(const GeometryView & a, const GeometryView & b);
template Float64 distanceBetweenBoundaries<Spherical>(const GeometryView & a, const GeometryView & b);

}

}
