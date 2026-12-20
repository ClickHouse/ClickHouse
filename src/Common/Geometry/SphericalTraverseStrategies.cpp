#include <Common/Geometry/SphericalTraverseStrategies.h>

#include <Common/Geometry/PointInGeometry.h>
#include <Common/Geometry/Side.h>
#include <Common/Geometry/SphericalTrig.h>

#include <limits>
#include <numbers>

namespace DB::Geo
{

namespace
{

using Detail::longitudeDistanceSigned;
using Detail::normalizeLongitude;

constexpr Float64 radians_to_degrees = 180.0 / std::numbers::pi;

bool longitudesEqual(Float64 longitude1, Float64 longitude2)
{
    return Math::equals(longitudeDistanceSigned(longitude1, longitude2), 0.0);
}

/// The side of a pole relative to an arc, for the question if a ring goes around the pole:
/// only the direction of the arc along the parallels matters.
struct SideOfPole
{
    static int apply(const Point & p1, const Point & p2, const Point & pole)
    {
        const Float64 longitude_difference = longitudeDistanceSigned(p1.x, p2.x);
        if (Math::equals(longitude_difference, 0.0) || Math::equals(longitude_difference, 180.0))
            return 0;

        if (Math::equals(pole.y, p1.y) || Math::equals(pole.y, p2.y))
            return 0;

        if (pole.y >= 0)
            return longitude_difference < 0 ? -1 : 1;
        return longitude_difference > 0 ? -1 : 1;
    }
};

/** The winding number of a ring around a point on the sphere, counted by the meridian of the point:
  * an arc that passes the meridian of the point adds 2 or -2, an arc that starts or ends on it adds 1 or -1,
  * if the point is on the proper side of the arc. The meridian continues on the other side of the sphere
  * (as the opposite meridian), and the arcs that pass it there are counted apart: they matter for a ring
  * that goes around a pole. Arcs between opposite meridians (through a pole) and arcs that end in a pole
  * have rules of their own.
  *
  * It is Boost.Geometry's spherical winding strategy, decision by decision. `SideStrategy` is `Side<Spherical>`
  * for a point, or `SideOfPole`.
  */
template <typename SideStrategy>
class SphericalWinding
{
public:
    static int pointInRing(const Point & point, PointsView ring)
    {
        /// Most arcs do not come near to the meridian of the point, nor to the opposite one, and count for nothing.
        /// It is so if both ends of an arc are to the east of the point, or both to the west, by more than `margin`
        /// and less than `180 - margin` degrees, and are not near to a pole:
        /// - the ends are not on the meridian of the point or on the opposite one within the tolerance,
        ///   the arc is not between opposite meridians, and no rule about the poles applies;
        /// - an arc is counted if its start is to the west of the point by less than the arc goes to the east
        ///   (or the same for the east and the west). Here the difference of the longitudes of the ends is the difference
        ///   of their distances from the point, less than the distance of the start: the arc ends before the meridian.
        ///   The same for the opposite meridian, from which the ends are `180 - distance` away.
        /// All these numbers are calculated with rounding errors of less than 1e-9 while the longitude of the point is
        /// not larger than a million degrees, so the margin makes every comparison certain.
        /// (A coordinate that is not a number is in no zone.)
        constexpr Float64 margin = PointInRing<Spherical>::zone_margin;
        const Float64 longitude = point.x;
        const bool has_zones = std::fabs(longitude) <= PointInRing<Spherical>::zone_max_longitude;

        /// 1: certainly to the west of the point; -1: certainly to the east; 0: the arcs of the vertex are examined.
        auto zone_of = [&](const Point & vertex) -> int
        {
            if (!has_zones || !(std::fabs(vertex.y) < PointInRing<Spherical>::zone_max_latitude))
                return 0;
            const Float64 distance = longitude - vertex.x;
            if (distance > margin && distance < 180.0 - margin)
                return 1;
            if (distance < -margin && distance > -(180.0 - margin))
                return -1;
            return 0;
        };

        State state;
        const size_t size = ring.size();
        int zone = size ? zone_of(ring[0]) : 0;
        for (size_t i = 1; i < size; ++i)
        {
            const int next_zone = zone_of(ring[i]);
            if (zone == 0 || zone != next_zone)
                if (!apply(point, ring[i - 1], ring[i], state))
                    break;
            zone = next_zone;
        }
        return state.code();
    }

private:
    struct State
    {
        int count = 0;
        int count_opposite = 0;
        int raw_count = 0;
        int raw_count_opposite = 0;
        bool touches = false;

        [[nodiscard]] int code() const
        {
            if (touches)
                return 0;

            if (raw_count != 0 && raw_count_opposite != 0)
            {
                /// The ring goes around a pole: to the right around the south pole, to the left around the north pole.
                if (raw_count > 0)
                    return (count + count_opposite) == 0 ? -1 : 1;
                return count == 0 ? -1 : 1;
            }
            return count == 0 ? -1 : 1;
        }
    };

    struct Count
    {
        int count = 0;
        /// The arc passes the opposite meridian.
        bool is_opposite = false;
    };

    /// Returns false if the answer is known: the point is on the arc.
    static bool apply(const Point & point, const Point & s1, const Point & s2, State & state)
    {
        bool equal1 = false;
        bool equal2 = false;
        bool is_arc_through_pole = false;

        Count segment;
        if (!checkTouch(point, s1, s2, state, equal1, equal2, is_arc_through_pole))
            segment = calculateCount(point, s1, s2, equal1, equal2, is_arc_through_pole);

        if (segment.count != 0)
        {
            if (!segment.is_opposite)
            {
                int side = 0;
                if (segment.count == 1 || segment.count == -1)
                {
                    side = sideEqual(point, equal1 ? s1 : s2, segment.count);
                }
                else if (!is_arc_through_pole)
                {
                    side = SideStrategy::apply(s1, s2, point);
                }
                else
                {
                    /// Through the north pole: going to the right, all points are on the right side.
                    side = Math::sign(segment.count) * (180.0 - s1.y - s2.y <= 180.0 ? -1 : 1);
                }

                if (side == 0)
                {
                    state.touches = true;
                    state.count = 0;
                    return false;
                }

                if (side * segment.count > 0)
                    state.count += segment.count;

                state.raw_count += segment.count;
            }
            else
            {
                state.count_opposite -= segment.count;
                state.raw_count_opposite -= segment.count;
            }
        }
        return !state.touches;
    }

    /// Returns true if the arc is not to be counted.
    static bool checkTouch(const Point & point, const Point & s1, const Point & s2, State & state,
        bool & equal1, bool & equal2, bool & is_arc_through_pole)
    {
        const bool equal1_strict = longitudesEqual(s1.x, point.x);
        const bool equal2_strict = longitudesEqual(s2.x, point.x);

        const Float64 opposite_longitude = point.x + (point.x <= 0 ? 180.0 : -180.0);
        const bool equal1_opposite = !equal1_strict && longitudesEqual(s1.x, opposite_longitude);
        const bool equal2_opposite = !equal2_strict && longitudesEqual(s2.x, opposite_longitude);
        equal1 = equal1_strict || equal1_opposite;
        equal2 = equal2_strict || equal2_opposite;

        const Float64 arc_longitude_difference = longitudeDistanceSigned(s1.x, s2.x);
        is_arc_through_pole = Math::equals(arc_longitude_difference, 180.0);
        if (is_arc_through_pole)
        {
            equal1 = equal2 = equal1 || equal2;
            if (Math::equals(std::fabs(point.y), 90.0))
                equal1 = equal2 = true;
        }

        /// An arc from a pole along the meridian of the point.
        if (longitudeDistanceSigned(s2.x, point.x) == 0)
        {
            const bool s1_north = Math::equals(s1.y, 90.0);
            const bool s1_south = Math::equals(s1.y, -90.0);
            if (s1_north || s1_south)
            {
                state.touches = s1_south ? s2.y > point.y : s2.y < point.y;
                return state.touches;
            }
        }

        if (longitudeDistanceSigned(s1.x, point.x) == 0)
        {
            const bool s2_north = Math::equals(s2.y, 90.0);
            const bool s2_south = Math::equals(s2.y, -90.0);
            if (s2_north || s2_south)
            {
                state.touches = s2_south ? s1.y > point.y : s1.y < point.y;
                return state.touches;
            }
        }

        if (equal1 && equal2)
        {
            if (!is_arc_through_pole)
            {
                /// The arc is along the meridian of the point or along the opposite one.
                if ((s1.y <= point.y && s2.y >= point.y) || (s2.y <= point.y && s1.y >= point.y))
                {
                    if (!equal1_opposite || !equal2_opposite)
                        state.touches = true;
                }
            }
            else if (180.0 - s1.y - s2.y <= 180.0)
            {
                /// Through the north pole.
                if ((equal1_strict && s1.y <= point.y) || (equal2_strict && s2.y <= point.y) || Math::equals(point.y, 90.0))
                    state.touches = true;
                else if (!equal1_strict && !equal2_strict && Math::equals(point.y, -90.0))
                    return false;
            }
            else
            {
                /// Through the south pole.
                if ((equal1_strict && s1.y >= point.y) || (equal2_strict && s2.y >= point.y) || Math::equals(point.y, -90.0))
                    state.touches = true;
                else if (!equal1_strict && !equal2_strict && Math::equals(point.y, 90.0))
                    return false;
            }
            return true;
        }
        return false;
    }

    static Count calculateCount(const Point & point, const Point & seg1, const Point & seg2, bool equal1, bool equal2, bool is_arc_through_pole)
    {
        const bool s1_is_pole = Math::equals(std::fabs(seg1.y), 90.0);
        const bool s2_is_pole = Math::equals(std::fabs(seg2.y), 90.0);

        /// An arc between the poles has no direction.
        if (s1_is_pole && s2_is_pole)
            return {};

        const Float64 p = point.x;
        Float64 s1 = seg1.x;
        Float64 s2 = seg2.x;

        /// A pole has no longitude: it is taken on another meridian than the point.
        if (s1_is_pole)
            s1 = (p != 0) ? 0 : 1;
        if (s2_is_pole)
            s2 = (p != 0) ? 0 : 1;

        const Float64 s1_p = longitudeDistanceSigned(s1, p);

        if (is_arc_through_pole)
            return Count{s1_p < 0 ? -2 : 2, false};

        const Float64 s1_s2 = longitudeDistanceSigned(s1, s2);

        if (equal1 || equal2)
            return Count{s1_s2 < 0 ? -1 : 1, longitudesEqual(p + 180.0, (equal1 ? s1 : s2))};

        if (Math::sign(s1_p) == Math::sign(s1_s2) && std::fabs(s1_p) < std::fabs(s1_s2))
            return Count{s1_s2 < 0 ? -2 : 2, false};

        const Float64 s1_p_opposite = longitudeDistanceSigned(s1, p + 180.0);

        if (Math::sign(s1_p_opposite) == Math::sign(s1_s2) && std::fabs(s1_p_opposite) < std::fabs(s1_s2))
            return Count{s1_s2 < 0 ? -2 : 2, true};

        return {};
    }

    /// An end of the arc is on the meridian of the point: the side of the point is taken relative to a short arc
    /// from this end along its parallel, in the direction of the arc.
    static int sideEqual(const Point & point, const Point & segment_end, int count)
    {
        if (Math::equals(point.y, segment_end.y))
            return 0;

        Float64 longitude = segment_end.x;
        if (count > 0)
            longitude += 1.0;
        else
            longitude -= 1.0;

        return SideStrategy::apply(segment_end, Point(normalizeLongitude(longitude), segment_end.y), point);
    }
};


/// The longitude of a point is normalized; a pole has the longitude 0.
Point normalizedPoint(const Point & point)
{
    Float64 longitude = normalizeLongitude(point.x);
    if (Math::equals(std::fabs(point.y), 90.0))
        longitude = 0;
    return Point(longitude, point.y);
}

/// The box that every box expands.
bool isInverseBox(const Box & box)
{
    const Float64 highest = std::numeric_limits<Float64>::max();
    const Float64 lowest = std::numeric_limits<Float64>::lowest();
    return box.min_corner.x == highest && box.min_corner.y == highest && box.max_corner.x == lowest && box.max_corner.y == lowest;
}

Box normalizedBox(const Box & box)
{
    if (isInverseBox(box))
        return box;

    Float64 longitude1 = box.min_corner.x;
    Float64 longitude2 = box.max_corner.x;
    const Float64 latitude1 = box.min_corner.y;
    const Float64 latitude2 = box.max_corner.y;

    /// A box of the whole width of the sphere is a band.
    const bool is_band = Math::largerOrEquals(std::fabs(longitude1 - longitude2), 360.0);

    longitude1 = normalizeLongitude(longitude1);
    longitude2 = normalizeLongitude(longitude2);

    if ((Math::equals(latitude1, -90.0) && Math::equals(latitude2, -90.0)) || (Math::equals(latitude1, 90.0) && Math::equals(latitude2, 90.0)))
    {
        longitude1 = longitude2 = 0;
    }
    else if (is_band)
    {
        longitude1 = -180.0;
        longitude2 = 180.0;
    }
    else if (longitude1 > longitude2)
    {
        longitude2 += 360.0;
    }

    return Box(Point(longitude1, latitude1), Point(longitude2, latitude2));
}

/// The box of the arc between two points.
Box arcEnvelope(const Point & point1, const Point & point2)
{
    const Point p1 = normalizedPoint(point1);
    const Point p2 = normalizedPoint(point2);

    Float64 lon1 = p1.x;
    Float64 lat1 = p1.y;
    Float64 lon2 = p2.x;
    Float64 lat2 = p2.y;

    /// The cosines and sines of the latitudes go along with the latitudes.
    const SphericalTrig trig1 = sphericalTrig(point1);
    const SphericalTrig trig2 = sphericalTrig(point2);
    Float64 cos_lat1 = trig1.cos_lat;
    Float64 sin_lat1 = trig1.sin_lat;
    Float64 cos_lat2 = trig2.cos_lat;
    Float64 sin_lat2 = trig2.sin_lat;

    auto swap_points = [&]
    {
        std::swap(lon1, lon2);
        std::swap(lat1, lat2);
        std::swap(cos_lat1, cos_lat2);
        std::swap(sin_lat1, sin_lat2);
    };

    auto swap_latitudes = [&]
    {
        std::swap(lat1, lat2);
        std::swap(cos_lat1, cos_lat2);
        std::swap(sin_lat1, sin_lat2);
    };

    /// A pole takes the longitude of the other point. The first point becomes the western one,
    /// so that the arc goes to the east by less than a half of the sphere.
    const bool is_pole1 = Math::equals(std::fabs(lat1), 90.0);
    const bool is_pole2 = Math::equals(std::fabs(lat2), 90.0);

    if (is_pole1 && is_pole2)
    {
        lon1 = 0;
        lon2 = 0;
    }
    else if (is_pole1 && !is_pole2)
    {
        lon1 = lon2;
    }
    else if (!is_pole1 && is_pole2)
    {
        lon2 = lon1;
    }

    if (lon1 == lon2)
    {
        if (lat1 > lat2)
            swap_latitudes();
    }
    else
    {
        if (lon1 > lon2)
            swap_points();

        if (std::fabs(lon1 - lon2) > 180.0)
        {
            lon1 += 360.0;
            swap_points();
        }
    }

    /// The directions of the arc at its ends.
    const Float64 lon1_radians = lon1 * degrees_to_radians;
    const Float64 lon2_radians = lon2 * degrees_to_radians;
    const Float64 longitude_difference = lon2_radians - lon1_radians;
    const Float64 cos_difference = std::cos(longitude_difference);
    const Float64 sin_difference = std::sin(longitude_difference);

    Float64 azimuth1 = std::atan2(sin_difference * cos_lat2, cos_lat1 * sin_lat2 - sin_lat1 * cos_lat2 * cos_difference);
    Float64 azimuth2 = std::atan2(sin_difference * cos_lat1, sin_lat2 * cos_lat1 * cos_difference - cos_lat2 * sin_lat1);

    if (lat1 > lat2)
    {
        swap_latitudes();
        std::swap(azimuth1, azimuth2);
    }

    /// If the arc turns from going to the north to going to the south (or back) between its ends,
    /// the vertex of its great circle, the point that is the nearest to a pole, is on the arc.
    constexpr Float64 half_pi = std::numbers::pi / 2;
    const bool has_vertex = azimuth1 < azimuth2 ? (azimuth1 < half_pi && half_pi < azimuth2) : (azimuth1 > half_pi && half_pi > azimuth2);
    if (has_vertex)
    {
        /// (A bound stays as it is if the latitude of the vertex is equal to it or is not a number.)
        const Float64 vertex_latitude = std::acos(std::fabs(cos_lat1 * std::sin(azimuth1)));
        if (lat1 + lat2 < 0)
        {
            const Float64 lat_min = -vertex_latitude * radians_to_degrees;
            lat1 = std::min(lat1, lat_min);
        }
        else
        {
            const Float64 lat_max = vertex_latitude * radians_to_degrees;
            lat2 = std::max(lat2, lat_max);
        }
    }

    return Box(Point(lon1, lat1), Point(lon2, lat2));
}

struct LongitudeInterval
{
    Float64 left;
    Float64 right;
};

/// The largest gap between intervals of longitudes: its ends, or zeros if the intervals have no gaps.
/// The intervals are swept in the order of their ends with a priority queue; the order of equal ends
/// (within the tolerance) is the one of the queue, and the same operations of the heap are done as Boost.Geometry does.
void maximumGap(const LongitudeInterval * intervals, size_t count, Float64 & gap_left, Float64 & gap_right)
{
    struct Event
    {
        Float64 time;
        bool is_start;
        const LongitudeInterval * interval;
    };

    /// The event that is earlier is on the top of the heap; of events at the same time, a start.
    auto later = [](const Event & event1, const Event & event2)
    {
        if (!Math::equals(event2.time, event1.time))
            return event2.time < event1.time;
        return event2.is_start && !event1.is_start;
    };

    Event heap[4];
    size_t heap_size = count;
    for (size_t i = 0; i < count; ++i)
        heap[i] = Event{intervals[i].left, true, &intervals[i]};
    std::make_heap(heap, heap + heap_size, later);

    size_t overlap_count = 0;
    gap_left = 0;
    gap_right = 0;
    while (heap_size != 0)
    {
        const Event event = heap[0];
        std::pop_heap(heap, heap + heap_size, later);
        --heap_size;

        if (event.is_start)
        {
            ++overlap_count;
            heap[heap_size] = Event{event.interval->right, false, event.interval};
            ++heap_size;
            std::push_heap(heap, heap + heap_size, later);
        }
        else
        {
            --overlap_count;
            if (overlap_count == 0 && heap_size != 0)
            {
                const Float64 next_time = heap[0].interval->left;
                const Float64 gap = next_time - event.time;
                if (gap > gap_right - gap_left)
                {
                    gap_left = event.time;
                    gap_right = next_time;
                }
            }
        }
    }
}

/// The smallest box that has two boxes. If the boxes are on the two sides of the antimeridian,
/// the box goes over it, unless the way around is shorter.
Box envelopeOfTwoBoxes(const Box boxes[2])
{
    const Box & lowest_box = Math::smaller(boxes[1].min_corner.y, boxes[0].min_corner.y) ? boxes[1] : boxes[0];
    const Box & highest_box = Math::smaller(boxes[0].max_corner.y, boxes[1].max_corner.y) ? boxes[1] : boxes[0];

    LongitudeInterval intervals[4];
    size_t count = 0;
    for (size_t i = 0; i < 2; ++i)
    {
        const Box & box = boxes[i];
        if (isInverseBox(box))
            continue;

        /// A box that is a pole has no longitudes.
        if (Math::equals(box.min_corner.y, 90.0) || Math::equals(box.max_corner.y, -90.0))
            continue;

        if (Math::larger(box.max_corner.x, 180.0))
        {
            intervals[count] = LongitudeInterval{box.min_corner.x, 180.0};
            ++count;
            intervals[count] = LongitudeInterval{-180.0, box.max_corner.x - 360.0};
            ++count;
        }
        else
        {
            intervals[count] = LongitudeInterval{box.min_corner.x, box.max_corner.x};
            ++count;
        }
    }

    Float64 lon_min = 0;
    Float64 lon_max = 0;
    if (count != 0)
    {
        size_t leftmost = 0;
        size_t rightmost = 0;
        for (size_t i = 1; i < count; ++i)
        {
            if (Math::smaller(intervals[i].left, intervals[leftmost].left))
                leftmost = i;
            if (Math::smaller(intervals[rightmost].right, intervals[i].right))
                rightmost = i;
        }
        lon_min = intervals[leftmost].left;
        lon_max = intervals[rightmost].right;

        if (Math::larger(lon_max - lon_min, 180.0))
        {
            Float64 gap_left = 0;
            Float64 gap_right = 0;
            maximumGap(intervals, count, gap_left, gap_right);
            const Float64 gap = gap_right - gap_left;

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

    return Box(Point(lon_min, lowest_box.min_corner.y), Point(lon_max, highest_box.max_corner.y));
}

}


int PointInRing<Spherical>::apply(const Point & point, PointsView ring)
{
    if (ring.size() < 4)
        return -1;
    return SphericalWinding<Side<Spherical>>::pointInRing(point, ring);
}

int PointInRing<Spherical>::applyToLine(const Point & point, PointsView line)
{
    if (line.size() < 2)
        return -1;
    return SphericalWinding<Side<Spherical>>::pointInRing(point, line);
}

Box EnvelopeStrategy<Spherical>::envelope(PointsView ring)
{
    if (ring.size() == 1)
    {
        const Point point = normalizedPoint(ring[0]);
        return Box(point, point);
    }

    Box box = arcEnvelope(ring[0], ring[1]);
    for (size_t i = 2; i < ring.size(); ++i)
    {
        Box boxes[2];
        boxes[0] = arcEnvelope(ring[i - 1], ring[i]);
        boxes[1] = normalizedBox(box);
        box = envelopeOfTwoBoxes(boxes);
    }

    /// A ring that goes all around the sphere along the parallels goes around a pole, if the pole is inside it.
    if (box.max_corner.x - box.min_corner.x >= 360.0)
    {
        Float64 lat_min = box.min_corner.y;
        Float64 lat_max = box.max_corner.y;

        if (Math::equals(lat_min, -90.0))
            lat_min = -90.0;
        if (Math::equals(lat_max, 90.0))
            lat_max = 90.0;

        auto is_pole_within = [&](Float64 pole_latitude)
        {
            return ring.size() >= 4 && SphericalWinding<SideOfPole>::pointInRing(Point(0, pole_latitude), ring) > 0;
        };

        if (lat_max < 90.0 && is_pole_within(90.0))
            lat_max = 90.0;
        if (lat_min > -90.0 && is_pole_within(-90.0))
            lat_min = -90.0;

        box.min_corner.y = lat_min;
        box.max_corner.y = lat_max;
    }

    return box;
}

void EnvelopeStrategy<Spherical>::expand(Box & box, const Box & other)
{
    Box boxes[2];
    boxes[0] = normalizedBox(other);
    boxes[1] = normalizedBox(box);
    box = envelopeOfTwoBoxes(boxes);
}

}
