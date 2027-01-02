#pragma once

#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Interrupt.h>

#include <cmath>
#include <limits>
#include <numbers>

/** What the functions of `Geography.h` share: points of the unit sphere as vectors, and the geometries
  * with the coordinates brought to the ranges of the longitude and of the latitude.
  * It is not for use outside of the `Geography*.cpp` files.
  */

namespace DB::Geo::GeographyDetail
{

inline constexpr Float64 pi = std::numbers::pi;
inline constexpr Float64 radians_per_degree = pi / 180;

/// The longitude as PostGIS makes it for the `geography` type: a value out of [-180, 180] is taken modulo 360 degrees
/// to (-180, 180]. The remainder is exact.
inline Float64 coerceLongitude(Float64 longitude)
{
    if (longitude >= -180 && longitude <= 180) [[likely]]
        return longitude;
    const Float64 r = std::remainder(longitude, 360.0);
    return r == -180 ? 180.0 : r;
}

/// The latitude as PostGIS makes it: a value out of [-90, 90] is taken modulo 360 degrees and reflected from the poles.
inline Float64 coerceLatitude(Float64 latitude)
{
    if (latitude >= -90 && latitude <= 90) [[likely]]
        return latitude;
    const Float64 r = std::remainder(latitude, 360.0);
    if (r > 90)
        return 180 - r;
    if (r < -90)
        return -180 - r;
    return r;
}

inline Point coercePoint(const Point & point)
{
    return Point(coerceLongitude(point.x), coerceLatitude(point.y));
}

inline bool isInRange(const Point & point)
{
    return point.x >= -180 && point.x <= 180 && point.y >= -90 && point.y <= 90;
}

/// A geometry with the coordinates in the ranges. If the coordinates of the original geometry are in the ranges
/// (almost always), it is the original geometry, and nothing is copied.
class GeographyInput
{
public:
    explicit GeographyInput(const GeometryView & geometry) : normalized(geometry)
    {
        bool in_range = true;
        for (const Part & part : geometry.parts)
        {
            checkInterrupt();
            for (size_t i = 0; i < part.size && in_range; ++i)
            {
                checkInterruptAtStep(i);
                in_range = isInRange(part.data[i]);
            }
        }
        if (in_range)
            return;

        size_t count = 0;
        for (const Part & part : geometry.parts)
            count += part.size;
        checkInterruptAfterPass(geometry.parts.size());
        points.reserve(count);
        for (const Part & part : geometry.parts)
        {
            checkInterrupt();
            for (size_t i = 0; i < part.size; ++i)
            {
                checkInterruptAtStep(i);
                points.push_back(coercePoint(part.data[i]));
            }
        }

        parts.reserve(geometry.parts.size());
        size_t offset = 0;
        for (const Part & part : geometry.parts)
        {
            checkInterrupt();
            parts.push_back(Part{points.data() + offset, part.size, part.starts_polygon});
            offset += part.size;
        }
        normalized.parts = std::span<const Part>(parts.data(), parts.size());
    }

    GeographyInput(const GeographyInput &) = delete;
    GeographyInput & operator=(const GeographyInput &) = delete;

    [[nodiscard]] const GeometryView & view() const { return normalized; }

private:
    GeometryView normalized;
    Vector<Point> points;
    Vector<Part> parts;
};


/// A point of the unit sphere (or any vector of the space).
struct Vec3
{
    Float64 x = 0;
    Float64 y = 0;
    Float64 z = 0;
};

inline Vec3 operator+(const Vec3 & a, const Vec3 & b)
{
    return Vec3{a.x + b.x, a.y + b.y, a.z + b.z};
}

inline Vec3 operator-(const Vec3 & a, const Vec3 & b)
{
    return Vec3{a.x - b.x, a.y - b.y, a.z - b.z};
}

inline Vec3 operator-(const Vec3 & a)
{
    return Vec3{-a.x, -a.y, -a.z};
}

inline Vec3 operator*(const Vec3 & a, Float64 k)
{
    return Vec3{a.x * k, a.y * k, a.z * k};
}

inline Float64 dot(const Vec3 & a, const Vec3 & b)
{
    return a.x * b.x + a.y * b.y + a.z * b.z;
}

inline Vec3 cross(const Vec3 & a, const Vec3 & b)
{
    return Vec3{a.y * b.z - a.z * b.y, a.z * b.x - a.x * b.z, a.x * b.y - a.y * b.x};
}

inline Float64 squaredNorm(const Vec3 & a)
{
    return dot(a, a);
}

inline Float64 norm(const Vec3 & a)
{
    return std::sqrt(dot(a, a));
}

inline bool sameVector(const Vec3 & a, const Vec3 & b)
{
    return a.x == b.x && a.y == b.y && a.z == b.z;
}

/// The vector of the unit length with the same direction; the vector itself if it is zero.
inline Vec3 normalized(const Vec3 & a)
{
    const Float64 length = norm(a);
    return length > 0 ? a * (1 / length) : a;
}

/// A normal to the plane of two points of the sphere and the center, twice as long as the cross product:
/// (a - b) x (a + b) = 2 * (a x b). For the points that are close to each other, it is much more accurate
/// than the cross product of the points: the difference of the points has no rounding error.
inline Vec3 planeNormal(const Vec3 & a, const Vec3 & b)
{
    return cross(a - b, a + b);
}

/// The square of the straight distance (the chord) between two points.
inline Float64 squaredChord(const Vec3 & a, const Vec3 & b)
{
    return squaredNorm(a - b);
}

/// The chord tells less and less about the angle as two points come to the opposite sides of the sphere: the chord
/// of nearly opposite points is 2 whatever the angle is, and its rounded square is the same for all the points within
/// 0.2 m of the opposite one on the Earth. The sum of two such points tells them apart: it is the chord between one
/// of them and the point opposite to the other one. Pairs with a squared chord above this (an angle of more
/// than 165.5 degrees) are compared by their sums.
constexpr Float64 far_squared_chord = 3.9375;

/// Whether the points `a` and `b` are nearer to each other than the points `c` and `d` are, given the squared chords
/// of the two pairs: the comparison of the angles, as exact for the opposite points as it is for the close ones.
inline bool isNearerPair(
    const Vec3 & a, const Vec3 & b, Float64 squared_chord_ab, const Vec3 & c, const Vec3 & d, Float64 squared_chord_cd)
{
    if (squared_chord_ab <= far_squared_chord || squared_chord_cd <= far_squared_chord) [[likely]]
        return squared_chord_ab < squared_chord_cd;
    return squaredNorm(a + b) > squaredNorm(c + d);
}

/// The angle between two vectors, in [0, pi]. It is accurate for small angles and for the ones that are close to pi.
inline Float64 angleBetween(const Vec3 & a, const Vec3 & b)
{
    return std::atan2(norm(cross(a, b)), dot(a, b));
}

/// The angle between two points of the sphere by the chord between them.
/// It is accurate for small angles, and for a chord of the points that are nearly antipodal it is not.
inline Float64 angleOfChord(Float64 chord)
{
    return 2 * std::asin(std::min(1.0, chord / 2));
}

/// A number that is not less than `angleOfChord(chord)`, without a call of a function: chord + chord^3 / 4.
inline Float64 angleBoundOfChord(Float64 chord)
{
    return std::min(pi, chord + chord * chord * chord / 4);
}

/// A number that is not less than the chord of an angle in [0, pi], without a call of a function: the first terms
/// of the series of 2 * sin(angle / 2), the last of them positive. It is infinite for larger angles.
inline Float64 chordBoundOfAngle(Float64 angle)
{
    if (!(angle < pi))
        return std::numeric_limits<Float64>::infinity();
    if (angle > 2)
    {
        /// Near pi, where the chord almost does not grow with the angle, that series is not tight enough to tell
        /// the angles from each other, and the geometries on the opposite sides of the Earth would be compared
        /// edge by edge. There the chord is 2 * cos((pi - angle) / 2), and the series of the cosine is tight.
        /// The rounded `pi` is less than the number pi, which makes the result only greater.
        const Float64 y = (pi - angle) / 2;
        const Float64 x = y * y;
        return 2 * (1 - x / 2 * (1 - x / 12 * (1 - x / 30 * (1 - x / 56)))) * (1 + 4e-15);
    }
    const Float64 x = angle * angle;
    return angle * (1 - x / 24 * (1 - x / 80 * (1 - x / 168 * (1 - x / 288)))) * (1 + 1e-15);
}

/// The sine and the cosine of an angle of [-pi / 4, pi / 4] by their Taylor series, with the errors below one unit
/// of the last place: the first omitted terms, x^19 / 19! and x^18 / 18!, are less than 2e-18. The coordinates
/// of every vertex go through it, and the distance between two points is mostly three such pairs, so it matters
/// that it takes a few nanoseconds: it is several times less than two calls of the library, which have to reduce
/// the argument and cannot be computed along with each other.
inline void sinCosOfSmallAngle(Float64 x, Float64 & sine, Float64 & cosine)
{
    const Float64 z = x * x;
    const Float64 z2 = z * z;
    const Float64 z4 = z2 * z2;

    /// sin(x) = x + x * z * (-1 / 3! + z / 5! - z^2 / 7! + ...). The sums are grouped by pairs (the Estrin scheme),
    /// so that the processor computes them at the same time.
    const Float64 sine_series = (-1.0 / 6 + z * (1.0 / 120))
        + z2 * (-1.0 / 5040 + z * (1.0 / 362880))
        + z4 * ((-1.0 / 39916800 + z * (1.0 / 6227020800.0)) + z2 * (-1.0 / 1307674368000.0 + z * (1.0 / 355687428096000.0)));
    sine = x + x * (z * sine_series);

    /// cos(x) = 1 - z / 2 + z^2 * (1 / 4! - z / 6! + z^2 / 8! - ...).
    const Float64 cosine_series = (1.0 / 24 - z * (1.0 / 720))
        + z2 * (1.0 / 40320 - z * (1.0 / 3628800))
        + z4 * ((1.0 / 479001600 - z * (1.0 / 87178291200.0)) + z2 * (1.0 / 20922789888000.0));
    /// The rounding error of the first difference, the largest one, is known exactly and is put back.
    const Float64 half = 0.5 * z;
    const Float64 head = 1 - half;
    cosine = head + (((1 - head) - half) + z2 * cosine_series);
}

/// The sine and the cosine of an angle in degrees. The angle is reduced to [-45, 45] degrees before it is converted
/// to radians, so the results are exact for the multiples of 90 degrees: the points with the longitudes -180 and 180
/// are one point, and so are the points of a pole with different longitudes.
inline void sinCosDegrees(Float64 degrees, Float64 & sine, Float64 & cosine)
{
    if (!(std::fabs(degrees) <= 360)) [[unlikely]]
    {
        /// The coordinates are in their ranges, so it is only for the values that are not finite: the results are NaN.
        const Float64 r = std::remainder(degrees, 360.0) * radians_per_degree;
        sine = std::sin(r);
        cosine = std::cos(r);
        return;
    }

    /// A product instead of a quotient: at the boundary of two quarters, any of them is good.
    const Float64 quarter = std::nearbyint(degrees * (1.0 / 90));
    /// The subtraction is exact.
    const Float64 r = (degrees - 90 * quarter) * radians_per_degree;
    Float64 s = 0;
    Float64 c = 0;
    sinCosOfSmallAngle(r, s, c);
    /// The turn by the whole quarters: the products with 0, 1 and -1 are exact. It is written without branches,
    /// because the quarter of an angle cannot be predicted. A zero result is always positive: it is the sum
    /// or the difference of two zeros that are not both negative.
    static constexpr Float64 quarter_cosines[4] = {1, 0, -1, 0};
    static constexpr Float64 quarter_sines[4] = {0, 1, 0, -1};
    const size_t index = static_cast<size_t>(static_cast<Int64>(quarter) & 3);
    sine = s * quarter_cosines[index] + c * quarter_sines[index];
    cosine = c * quarter_cosines[index] - s * quarter_sines[index];
}

/// The point of the unit sphere with the longitude and the latitude in degrees.
inline Vec3 toVector(const Point & point)
{
    Float64 sin_lon = 0;
    Float64 cos_lon = 0;
    Float64 sin_lat = 0;
    Float64 cos_lat = 0;
    sinCosDegrees(point.x, sin_lon, cos_lon);
    sinCosDegrees(point.y, sin_lat, cos_lat);
    return Vec3{cos_lat * cos_lon, cos_lat * sin_lon, sin_lat};
}

/// The difference `to - from` of two longitudes in degrees, as an angle in [-180, 180].
/// Between two points on the two sides of the antimeridian the difference is about 360, and it is rounded there
/// to 6e-14 degrees. What is lost, up to 3 nm on the Earth, can be all the distance between two points next to the
/// antimeridian: they would be at the distance zero, while they are different points for PostGIS however close they are.
/// So the lost part is found (the rounding error of a sum of two numbers is a number that can be calculated:
/// Knuth, The Art of Computer Programming, 4.2.2) and added after the whole turn is subtracted, which is exact.
inline Float64 longitudeDifference(Float64 from, Float64 to)
{
    const Float64 difference = to - from;
    if (!(std::fabs(difference) > 180)) [[likely]]
        return difference;
    const Float64 to_part = difference + from;
    const Float64 from_part = difference - to_part;
    const Float64 lost = (to - to_part) + (-from - from_part);
    return (difference - std::copysign(360.0, difference)) + lost;
}

/// The angle between two points by their coordinates, in [0, pi]. Its error is a few units of 1e-16 for all pairs
/// of points: for the ones that are close to each other, for the nearly antipodal ones and for the ones on the two
/// sides of the antimeridian.
inline Float64 angleBetweenPoints(const Point & p, const Point & q)
{
    Float64 sin_lat1 = 0;
    Float64 cos_lat1 = 0;
    Float64 sin_lat2 = 0;
    Float64 cos_lat2 = 0;
    Float64 sin_lon12 = 0;
    Float64 cos_lon12 = 0;
    sinCosDegrees(p.y, sin_lat1, cos_lat1);
    sinCosDegrees(q.y, sin_lat2, cos_lat2);
    sinCosDegrees(longitudeDifference(p.x, q.x), sin_lon12, cos_lon12);
    const Float64 x = cos_lat2 * sin_lon12;
    const Float64 y = cos_lat1 * sin_lat2 - sin_lat1 * cos_lat2 * cos_lon12;
    const Float64 z = sin_lat1 * sin_lat2 + cos_lat1 * cos_lat2 * cos_lon12;
    return std::atan2(std::sqrt(x * x + y * y), z);
}

inline constexpr size_t npos = static_cast<size_t>(-1);

/// An edge of a geometry: the arc between two points, or one point.
struct Edge
{
    Vec3 a;
    Vec3 b;
    /// The indexes of the ends in the geometry.
    size_t index_a = 0;
    size_t index_b = 0;
    /// `planeNormal` of the ends and its squared length: zero if the edge is a point.
    Vec3 normal;
    Float64 squared_normal = 0;

    Edge(const Vec3 & point, size_t index) : a(point), b(point), index_a(index), index_b(index) {}

    Edge(const Vec3 & a_, size_t index_a_, const Vec3 & b_, size_t index_b_)
        : a(a_), b(b_), index_a(index_a_), index_b(index_b_), normal(planeNormal(a_, b_)), squared_normal(squaredNorm(normal))
    {
    }
};

/// The point of the edge that is the nearest to `p`, and its index if it is an end of the edge (otherwise `npos`).
inline void nearestOnEdge(const Vec3 & p, const Edge & edge, Vec3 & point, size_t & vertex)
{
    if (edge.squared_normal > 0)
    {
        /// The direction of the projection of the point to the plane of the great circle. It is inside the arc
        /// if it is on the left of the first end and on the right of the second one.
        ///
        /// It is a vector product with the normal, so it is in the plane whatever the rounding errors are. The difference
        /// of the point and of its part along the normal is not: for a point near a pole of the great circle it is
        /// what the rounding leaves, which is not a point of the great circle at all. Near a pole the direction
        /// in the plane is not accurate either, but there every point of the great circle is at the same distance.
        const Vec3 q = cross(edge.normal, cross(p, edge.normal));
        if (squaredNorm(q) > 0 && dot(cross(edge.a, q), edge.normal) >= 0 && dot(cross(q, edge.b), edge.normal) >= 0)
        {
            point = normalized(q);
            vertex = npos;
            /// If it is an end up to the rounding errors, let it be the end: its coordinates are known exactly.
            constexpr Float64 same_point = 4e-32;
            if (squaredChord(point, edge.a) <= same_point)
            {
                point = edge.a;
                vertex = edge.index_a;
            }
            else if (squaredChord(point, edge.b) <= same_point)
            {
                point = edge.b;
                vertex = edge.index_b;
            }
            return;
        }
    }

    /// The first end, unless the second one is nearer.
    if (!isNearerPair(p, edge.b, squaredChord(p, edge.b), p, edge.a, squaredChord(p, edge.a)))
    {
        point = edge.a;
        vertex = edge.index_a;
    }
    else
    {
        point = edge.b;
        vertex = edge.index_b;
    }
}

/// The point of the arc from `a` to `b` at the angle from `a`.
inline Vec3 pointOnArc(const Vec3 & a, const Vec3 & b, Float64 angle)
{
    const Vec3 normal = planeNormal(a, b);
    if (squaredNorm(normal) == 0)
        return a;
    /// The direction of the arc at its start.
    const Vec3 direction = normalized(cross(normal, a));
    return normalized(a * std::cos(angle) + direction * std::sin(angle));
}

/// PostGIS takes two points for one point if both their longitudes and their latitudes in radians differ
/// by no more than this (about 0.3 micrometers): the distance between such points is zero.
inline constexpr Float64 same_point_tolerance = 5e-14;

/// The rule was found by the results of PostGIS for pairs of close points, up to the last bit: the radians are
/// `pi * x / 180` (the product with `pi / 180` is rounded differently), and the longitude -180 is 180,
/// so the points on the two sides of the antimeridian are different points, however close they are.
inline bool isSamePoint(const Point & p, const Point & q)
{
    const Float64 px = p.x == -180 ? 180.0 : p.x;
    const Float64 qx = q.x == -180 ? 180.0 : q.x;
    /// The tolerance is 2.9e-12 degrees: most pairs of points are told apart without the divisions.
    constexpr Float64 surely_different = 1e-11;
    if (!(std::fabs(px - qx) <= surely_different && std::fabs(p.y - q.y) <= surely_different))
        return false;
    return std::fabs(pi * px / 180 - pi * qx / 180) <= same_point_tolerance
        && std::fabs(pi * p.y / 180 - pi * q.y / 180) <= same_point_tolerance;
}

/// The longitude and the latitude in degrees of the direction of a vector. The longitude is in (-180, 180];
/// at the poles it is what `atan2` gives for the rounding errors of the vector.
inline Point toPoint(const Vec3 & v)
{
    Float64 lon = std::atan2(v.y, v.x) / radians_per_degree;
    const Float64 lat = std::atan2(v.z, std::sqrt(v.x * v.x + v.y * v.y)) / radians_per_degree;
    if (lon == -180)
        lon = 180;
    return Point(lon, lat);
}

}
