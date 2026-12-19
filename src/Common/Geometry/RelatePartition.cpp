#include <Common/Geometry/RelatePartition.h>

#include <Common/Geometry/SphericalLongitude.h>
#include <Common/Geometry/SphericalTrig.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>
#include <numbers>
#include <utility>

namespace DB::Geo::Detail
{

namespace
{

constexpr Float64 pi = std::numbers::pi;
constexpr Float64 half_pi = pi / 2;
constexpr Float64 two_pi = 2 * pi;
constexpr Float64 radians_to_degrees = 180.0 / pi;

bool sameBits(Float64 left, Float64 right)
{
    return std::bit_cast<UInt64>(left) == std::bit_cast<UInt64>(right);
}

/// A point that is far from the antimeridian and from the poles: nothing is to be done to its longitude.
bool isPlainPoint(const Point & point)
{
    return point.x > -179.0 && point.x < 179.0 && point.y > -89.0 && point.y < 89.0;
}

/// The same for a box: its longitudes are in order and in one turn, and it is not a pole.
bool isPlainBox(const Box & box)
{
    return box.min_corner.x > -179.0 && box.max_corner.x < 179.0 && box.min_corner.x <= box.max_corner.x
        && box.min_corner.y > -89.0 && box.min_corner.y < 89.0 && box.max_corner.y > -89.0 && box.max_corner.y < 89.0;
}

/// The longitude of a point is brought to one turn; a pole has the longitude 0.
Point normalizedPoint(const Point & point)
{
    if (isPlainPoint(point))
        return point;

    Float64 longitude = normalizeLongitude(point.x);
    if (Math::equals(std::fabs(point.y), 90.0))
        longitude = 0;
    return Point(longitude, point.y);
}

bool isInverseBox(const Box & box)
{
    constexpr Float64 highest = std::numeric_limits<Float64>::max();
    constexpr Float64 lowest = std::numeric_limits<Float64>::lowest();
    return box.min_corner.x == highest && box.min_corner.y == highest && box.max_corner.x == lowest && box.max_corner.y == lowest;
}

/// The longitudes of a box are brought to one turn, the eastern one not less than the western one.
Box normalizedBox(const Box & box)
{
    if (isPlainBox(box))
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
        longitude1 = 0;
        longitude2 = 0;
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

/// The values of the functions that the box of an arc needs. The box is found twice, from the ends in degrees and
/// in radians, and almost always with the same arguments of the functions (not always: the two ways differ
/// in the rounding of a longitude that is moved by a turn). A value is taken from here only for the same bits
/// of the arguments, so it is the value that the function would give.
struct ArcTrigMemo
{
    /// The values of the functions for an argument that is not a number are not numbers: the tables start with that.
    Float64 difference = std::numeric_limits<Float64>::quiet_NaN();
    Float64 cos_difference = std::numeric_limits<Float64>::quiet_NaN();
    Float64 sin_difference = std::numeric_limits<Float64>::quiet_NaN();

    struct Atan2
    {
        Float64 y = std::numeric_limits<Float64>::quiet_NaN();
        Float64 x = 0;
        Float64 value = std::numeric_limits<Float64>::quiet_NaN();
    };
    Atan2 atan2_values[2];
    size_t atan2_next = 0;

    Float64 sin_argument = std::numeric_limits<Float64>::quiet_NaN();
    Float64 sin_value = std::numeric_limits<Float64>::quiet_NaN();
    Float64 acos_argument = std::numeric_limits<Float64>::quiet_NaN();
    Float64 acos_value = std::numeric_limits<Float64>::quiet_NaN();

    void differenceOfLongitudes(Float64 value)
    {
        if (!sameBits(value, difference))
        {
            difference = value;
            cos_difference = std::cos(value);
            sin_difference = std::sin(value);
        }
    }

    Float64 atan2(Float64 y, Float64 x)
    {
        for (const Atan2 & entry : atan2_values)
            if (sameBits(entry.y, y) && sameBits(entry.x, x))
                return entry.value;

        Atan2 & entry = atan2_values[atan2_next];
        atan2_next = 1 - atan2_next;
        entry.y = y;
        entry.x = x;
        entry.value = std::atan2(y, x);
        return entry.value;
    }

    Float64 sin(Float64 argument)
    {
        if (!sameBits(argument, sin_argument))
        {
            sin_argument = argument;
            sin_value = std::sin(argument);
        }
        return sin_value;
    }

    Float64 acos(Float64 argument)
    {
        if (!sameBits(argument, acos_argument))
        {
            acos_argument = argument;
            acos_value = std::acos(argument);
        }
        return acos_value;
    }
};

struct Degrees
{
    static constexpr Float64 half_period = 180.0;
    static constexpr Float64 period = 360.0;
    static constexpr Float64 max_latitude = 90.0;
    static Float64 toRadians(Float64 value) { return value * degrees_to_radians; }
    static Float64 fromRadians(Float64 value) { return value * radians_to_degrees; }
};

struct Radians
{
    static constexpr Float64 half_period = pi;
    static constexpr Float64 period = two_pi;
    static constexpr Float64 max_latitude = half_pi;
    static Float64 toRadians(Float64 value) { return value; }
    static Float64 fromRadians(Float64 value) { return value; }
};

/// An end of an arc: its coordinates in the units of the calculation, with the cosine and the sine of its latitude.
struct ArcEnd
{
    Float64 lon;
    Float64 lat;
    Float64 cos_lat;
    Float64 sin_lat;
};

/// Whether a direction `atan2(y, x)` is less (-1) or greater (1) than a quarter of a turn (the direction to the east),
/// if it is known without the arc tangent; 0 otherwise.
/// The arc tangent is within about 1e-16 of the angle, and the quarter of a turn as a number is within 1e-16 of itself,
/// so an angle that is farther than 1e-12 from it is on its side as a number too.
int sideOfEast(Float64 y, Float64 x)
{
    if (y < 0)
        return -1;
    if (y > 0)
    {
        if (x > y * 1e-12)
            return -1;
        if (x < y * -1e-12)
            return 1;
    }
    return 0;
}

/// The box of an arc: on return the first end is its corner of the smallest coordinates, the second end is the other
/// one. The arc reaches beyond the latitudes of its ends if its direction turns from the north to the south
/// (or back) between them: then the latitude of the vertex of its great circle is taken.
/// The ends are in the units `Units`, with their longitudes in one turn.
template <typename Units>
void arcBox(ArcEnd & end1, ArcEnd & end2, ArcTrigMemo & memo)
{
    /// A pole takes the longitude of the other point. The first point becomes the western one,
    /// so that the arc goes to the east by less than a half of the sphere.
    const bool is_pole1 = Math::equals(std::fabs(end1.lat), Units::max_latitude);
    const bool is_pole2 = Math::equals(std::fabs(end2.lat), Units::max_latitude);

    if (is_pole1 && is_pole2)
    {
        end1.lon = 0;
        end2.lon = 0;
    }
    else if (is_pole1)
    {
        end1.lon = end2.lon;
    }
    else if (is_pole2)
    {
        end2.lon = end1.lon;
    }

    auto swap_latitudes = [&]
    {
        std::swap(end1.lat, end2.lat);
        std::swap(end1.cos_lat, end2.cos_lat);
        std::swap(end1.sin_lat, end2.sin_lat);
    };

    if (end1.lon == end2.lon)
    {
        if (end1.lat > end2.lat)
            swap_latitudes();
    }
    else
    {
        if (end1.lon > end2.lon)
            std::swap(end1, end2);

        if (std::fabs(end1.lon - end2.lon) > Units::half_period)
        {
            end1.lon += Units::period;
            std::swap(end1, end2);
        }
    }

    /// The directions of the arc at its ends are the arc tangents of these.
    memo.differenceOfLongitudes(Units::toRadians(end2.lon) - Units::toRadians(end1.lon));
    const Float64 y1 = memo.sin_difference * end2.cos_lat;
    const Float64 x1 = end1.cos_lat * end2.sin_lat - end1.sin_lat * end2.cos_lat * memo.cos_difference;
    const Float64 y2 = memo.sin_difference * end1.cos_lat;
    const Float64 x2 = end2.sin_lat * end1.cos_lat * memo.cos_difference - end2.cos_lat * end1.sin_lat;

    /// The arc has the vertex of its great circle if one of the directions is less than a quarter of a turn
    /// and the other one is greater. Almost always it is seen without the directions themselves.
    bool has_vertex = false;
    const int side1 = sideOfEast(y1, x1);
    const int side2 = sideOfEast(y2, x2);
    if (side1 != 0 && side2 != 0)
    {
        has_vertex = side1 != side2;
    }
    else
    {
        const Float64 azimuth1 = memo.atan2(y1, x1);
        const Float64 azimuth2 = memo.atan2(y2, x2);
        has_vertex = azimuth1 < azimuth2 ? (azimuth1 < half_pi && half_pi < azimuth2) : (azimuth1 > half_pi && half_pi > azimuth2);
    }

    const bool swapped = end1.lat > end2.lat;
    if (swapped)
        swap_latitudes();

    if (has_vertex)
    {
        /// The direction at the end of the lower latitude.
        const Float64 azimuth = swapped ? memo.atan2(y2, x2) : memo.atan2(y1, x1);
        const Float64 vertex_latitude = memo.acos(std::fabs(end1.cos_lat * memo.sin(azimuth)));
        if (end1.lat + end2.lat < 0)
        {
            const Float64 lat_min = Units::fromRadians(-vertex_latitude);
            end1.lat = std::min(end1.lat, lat_min);
        }
        else
        {
            const Float64 lat_max = Units::fromRadians(vertex_latitude);
            end2.lat = std::max(end2.lat, lat_max);
        }
    }
}

/// The side of a direction relative to the direction of an arc, both taken at the first end of the arc:
/// -1 on the right, 1 on the left, 0 along the arc or against it.
int sideOfDirection(Float64 azimuth_of_arc, Float64 azimuth_of_point)
{
    Float64 difference = azimuth_of_arc - azimuth_of_point;
    while (difference > pi)
        difference -= two_pi;
    while (difference <= -pi)
        difference += two_pi;

    if (Math::equals(difference, 0.0) || Math::equals(difference, pi) || Math::equals(difference, -pi))
        return 0;
    return difference > 0 ? -1 : 1;
}

}


void expandSphereBoxByPoint(Box & box, const Point & point)
{
    const Point normalized = normalizedPoint(point);

    if (isInverseBox(box))
    {
        const Float64 longitude = normalized.x * degrees_to_radians * radians_to_degrees;
        const Float64 latitude = normalized.y * degrees_to_radians * radians_to_degrees;
        box = Box(Point(longitude, latitude), Point(longitude, latitude));
        return;
    }

    box = normalizedBox(box);

    /// (For a point and a box that are far from the antimeridian and the poles nothing was done up to here.)
    const Float64 p_lon = normalized.x;
    const Float64 p_lat = normalized.y;
    Float64 b_lon_min = box.min_corner.x;
    Float64 b_lat_min = box.min_corner.y;
    Float64 b_lon_max = box.max_corner.x;
    Float64 b_lat_max = box.max_corner.y;

    /// A pole has every longitude.
    if (Math::equals(std::fabs(p_lat), 90.0))
    {
        box.min_corner.y = std::min(p_lat, b_lat_min);
        box.max_corner.y = std::max(p_lat, b_lat_max);
        return;
    }

    /// A box that is a pole takes the longitude of the point.
    if (Math::equals(b_lat_min, b_lat_max) && Math::equals(std::fabs(b_lat_min), 90.0))
    {
        box = Box(Point(p_lon, std::min(p_lat, b_lat_min)), Point(p_lon, std::max(p_lat, b_lat_max)));
        return;
    }

    b_lat_min = std::min(b_lat_min, p_lat);
    b_lat_max = std::max(b_lat_max, p_lat);

    if (Math::smaller(p_lon, b_lon_min))
    {
        /// The point is to the west of the box, or, a turn later, to the east of it: the nearer side is extended.
        const Float64 p_lon_shifted = p_lon + 360.0;
        if (Math::larger(p_lon_shifted, b_lon_max))
        {
            if (Math::smaller(b_lon_min - p_lon, p_lon_shifted - b_lon_max))
                b_lon_min = p_lon;
            else
                b_lon_max = p_lon_shifted;
        }
    }
    else if (Math::larger(p_lon, b_lon_max))
    {
        if (b_lon_min < 0 && Math::larger(p_lon - b_lon_max, 360.0 - p_lon + b_lon_min))
        {
            b_lon_min = p_lon;
            b_lon_max += 360.0;
        }
        else
        {
            b_lon_max = p_lon;
        }
    }

    box = Box(Point(b_lon_min, b_lat_min), Point(b_lon_max, b_lat_max));
}


SphereBoxTrig::SphereBoxTrig()
{
    /// No latitude that is a number has these bits, and for the one that is not a number the values are right.
    for (Entry & entry : entries)
    {
        entry.bits = std::bit_cast<UInt64>(std::numeric_limits<Float64>::quiet_NaN());
        entry.cosine = std::numeric_limits<Float64>::quiet_NaN();
        entry.sine = std::numeric_limits<Float64>::quiet_NaN();
    }
}

const SphereBoxTrig::Entry & SphereBoxTrig::of(Float64 latitude)
{
    const UInt64 bits = std::bit_cast<UInt64>(latitude);
    for (const Entry & entry : entries)
        if (entry.bits == bits)
            return entry;

    Entry & entry = entries[next];
    next = (next + 1) % size;
    entry.bits = bits;
    entry.cosine = std::cos(latitude);
    entry.sine = std::sin(latitude);
    return entry;
}


SphereSegment::LatitudeTrig::LatitudeTrig(const Point & point)
{
    const Float64 latitude = point.y * degrees_to_radians;
    cos_lat = std::cos(latitude);
    sin_lat = std::sin(latitude);
}

SphereSegment::SphereSegment(const Point & first, const Point & second, const LatitudeTrig & trig1, const LatitudeTrig & trig2)
    : points{first, second}
{
    const Point normalized1 = normalizedPoint(first);
    const Point normalized2 = normalizedPoint(second);

    ArcTrigMemo memo;

    /// From the ends in degrees.
    {
        ArcEnd end1{normalized1.x, normalized1.y, trig1.cos_lat, trig1.sin_lat};
        ArcEnd end2{normalized2.x, normalized2.y, trig2.cos_lat, trig2.sin_lat};
        arcBox<Degrees>(end1, end2, memo);
        envelope = Box(Point(end1.lon, end1.lat), Point(end2.lon, end2.lat));
    }

    /// From the ends in radians, the western one first.
    ArcEnd end1{normalized1.x * degrees_to_radians, normalized1.y * degrees_to_radians, trig1.cos_lat, trig1.sin_lat};
    ArcEnd end2{normalized2.x * degrees_to_radians, normalized2.y * degrees_to_radians, trig2.cos_lat, trig2.sin_lat};
    if (end1.lon > end2.lon)
        std::swap(end1, end2);

    lon1 = end1.lon;
    lat1 = end1.lat;
    lon2 = end2.lon;
    lat2 = end2.lat;
    cos_lat1 = end1.cos_lat;
    sin_lat1 = end1.sin_lat;
    cos_lat2 = end2.cos_lat;
    sin_lat2 = end2.sin_lat;

    arcBox<Radians>(end1, end2, memo);
    radian_envelope = Box(
        Point(end1.lon / degrees_to_radians, end1.lat / degrees_to_radians), Point(end2.lon / degrees_to_radians, end2.lat / degrees_to_radians));

    memo.differenceOfLongitudes(lon2 - lon1);
    azimuth_y = memo.sin_difference * cos_lat2;
    azimuth_x = cos_lat1 * sin_lat2 - sin_lat1 * cos_lat2 * memo.cos_difference;

    bounds = PointInRing<Spherical>::bounds(PointsView(points, 2));
}

bool SphereSegment::overlapsByDirections(const Box & box, SphereBoxTrig & box_trig) const
{
    const Float64 b_lon_min = box.min_corner.x * degrees_to_radians;
    const Float64 b_lat_min = box.min_corner.y * degrees_to_radians;
    const Float64 b_lon_max = box.max_corner.x * degrees_to_radians;
    const Float64 b_lat_max = box.max_corner.y * degrees_to_radians;

    const Float64 azimuth = std::atan2(azimuth_y, azimuth_x);

    /// The directions from the first end of the arc to the corners of the box.
    const SphereBoxTrig::Entry trig_min = box_trig.of(b_lat_min);
    const SphereBoxTrig::Entry trig_max = box_trig.of(b_lat_max);

    const Float64 to_west = b_lon_min - lon1;
    const Float64 cos_to_west = std::cos(to_west);
    const Float64 sin_to_west = std::sin(to_west);
    const Float64 to_east = b_lon_max - lon1;
    const Float64 cos_to_east = std::cos(to_east);
    const Float64 sin_to_east = std::sin(to_east);

    auto direction = [&](Float64 cos_difference, Float64 sin_difference, const SphereBoxTrig::Entry & trig)
    {
        return std::atan2(sin_difference * trig.cosine, cos_lat1 * trig.sine - sin_lat1 * trig.cosine * cos_difference);
    };

    const int side0 = sideOfDirection(azimuth, direction(cos_to_west, sin_to_west, trig_min));
    const int side1 = sideOfDirection(azimuth, direction(cos_to_east, sin_to_east, trig_min));
    const int side2 = sideOfDirection(azimuth, direction(cos_to_west, sin_to_west, trig_max));
    const int side3 = sideOfDirection(azimuth, direction(cos_to_east, sin_to_east, trig_max));

    if (side0 == 0 || side1 == 0 || side2 == 0 || side3 == 0)
        return true;

    const bool all_positive = side0 > 0 && side1 > 0 && side2 > 0 && side3 > 0;
    const bool all_non_positive = !(side0 > 0 || side1 > 0 || side2 > 0 || side3 > 0);

    /// The vertex of the great circle of the arc is in the northern hemisphere.
    const bool vertex_north = lat1 + lat2 > 0;

    if ((all_positive && vertex_north) || (all_non_positive && !vertex_north))
        return false;

    if (!all_positive && !all_non_positive)
        return true;

    /// All corners are on the side of the vertex: the arc can pass over the box, between it and the pole.
    if ((lat1 < b_lat_min && vertex_north) || (lat1 > b_lat_max && !vertex_north))
    {
        const Float64 vertex_lat = (vertex_north ? radian_envelope.max_corner.y : radian_envelope.min_corner.y) * degrees_to_radians;
        /// The latitude of the box that is the nearest to the equator.
        const Float64 b_lat_below = vertex_north ? b_lat_min : b_lat_max;

        Float64 vertex_lon = 0;
        if (Math::equals(vertex_lat, lat1))
        {
            vertex_lon = lon1;
        }
        else if (Math::equals(vertex_lat, lat2))
        {
            vertex_lon = lon2;
        }
        else if (Math::equals(lon1, lon2))
        {
            vertex_lon = std::max(lat1, lat2);
        }
        else
        {
            const Float64 sin_difference = std::sin(lon1 - lon2);
            const Float64 cos_difference = std::cos(lon1 - lon2);
            const Float64 cos_vertex_lat = std::cos(vertex_lat);
            const Float64 a = sin_lat1 * cos_lat2 * cos_vertex_lat * sin_difference;
            const Float64 b = sin_lat1 * cos_lat2 * cos_vertex_lat * cos_difference - cos_lat1 * sin_lat2 * cos_vertex_lat;
            const Float64 from_first = std::atan2(b, a) + pi;

            vertex_lon = std::fmod(lon1 + from_first, 2 * pi);
            if (vertex_lat < 0)
                vertex_lon -= pi;
            if (std::fabs(lon1 - lon2) > pi)
                vertex_lon -= pi;
        }

        if (vertex_lon >= b_lon_min && vertex_lon <= b_lon_max && std::fabs(vertex_lat) > std::fabs(b_lat_below))
            return true;
    }

    return false;
}

}
