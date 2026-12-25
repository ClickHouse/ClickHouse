#include <Common/Geometry/Geography.h>

#include <Common/Exception.h>
#include <Common/Geometry/GeographyGeodesic.h>
#include <Common/Geometry/GeographySphere.h>
#include <Common/Geometry/Interrupt.h>

#include <cmath>
#include <optional>

/** The measures (the area, the length, the perimeter), the azimuth and the projection of a point, the densification
  * and the linear referencing on the surface of the Earth.
  *
  * What is calculated on the spheroid and what on the sphere, and in which order, is what PostGIS 3.7 does;
  * it was found by its results:
  * - the lengths on the sphere are the sums of the arcs of great circles, on the spheroid of the geodesics;
  * - the point at a fraction of a line is found in the segment where the fraction falls: on the spheroid, it is
  *   on the geodesic from the start of the segment to its end at the distance that remains; on the sphere,
  *   it is on the great circle at the same fraction of the segment;
  * - the fraction of a point is the length of the line up to the point of the line that is the nearest to it
  *   on the sphere (where the segments are arcs of great circles), divided by the length of the line;
  * - the densification halves the segments on the sphere.
  */

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace Geo
{

namespace
{

using namespace GeographyDetail;

enum class Surface : UInt8
{
    Sphere,
    Spheroid,
};

/// PostGIS takes a distance for zero, and the coordinates of two points in degrees for equal ones,
/// if they are not more than this.
constexpr Float64 zero_tolerance = 5e-14;

/// The distance between two points in meters.
inline Float64 distanceBetweenPoints(Surface surface, const Point & a, const Point & b)
{
    return surface == Surface::Sphere ? angleBetweenPoints(a, b) * wgs84_mean_radius : geodesicInverseDistance(a.x, a.y, b.x, b.y);
}

/// The longitude that the geodesic functions return is in [-180, 180].
inline Point makePoint(Float64 longitude, Float64 latitude)
{
    return Point(longitude == -180 ? 180.0 : longitude, latitude);
}

/// The sum of the lengths of the lines of a geometry, or of its rings.
Float64 lengthOfParts(Surface surface, const GeometryView & geometry)
{
    const bool is_areal = geometry.dimension == Dimension::Areal;
    Float64 length = 0;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (part.size < 2)
            continue;
        const Point first = coercePoint(part.data[0]);
        Point previous = first;
        for (size_t i = 1; i < part.size; ++i)
        {
            /// The distance on the sphere or on the spheroid: from tens to hundreds of nanoseconds.
            checkInterrupt();
            const Point current = coercePoint(part.data[i]);
            length += distanceBetweenPoints(surface, previous, current);
            previous = current;
        }
        /// A ring that is not closed gets its closing edge.
        if (is_areal && !(previous == first))
            length += distanceBetweenPoints(surface, previous, first);
    }
    return length;
}

/// The area of the smaller of the two parts into which a ring divides the spheroid.
Float64 ringArea(const Part & part)
{
    size_t count = part.size;
    if (count != 0 && part.data[0] == part.data[count - 1])
        --count;
    if (count < 3)
        return 0;

    GeodesicPolygonArea polygon;
    for (size_t i = 0; i < count; ++i)
    {
        /// An edge is a geodesic problem.
        checkInterrupt();
        const Point point = coercePoint(part.data[i]);
        polygon.add(point.x, point.y);
    }
    return std::fabs(polygon.signedArea());
}

/// The point of an argument that must be a point; nothing if it is an empty point.
std::optional<Point> pointArgument(const GeometryView & geometry, const char * function, const char * argument)
{
    if (geometry.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: the {} argument is not a point", function, argument);
    for (const Part & part : geometry.parts)
        if (part.size != 0)
            return coercePoint(part.data[0]);
    return std::nullopt;
}

Point nonEmptyPoint(const std::optional<Point> & point, const char * function, const char * argument)
{
    if (!point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: the {} argument is an empty point", function, argument);
    return *point;
}

/// The points are one point for `ST_Azimuth` and `ST_Project`: there is no direction from one to the other.
inline bool hasNoDirection(const Point & from, const Point & to)
{
    return std::fabs(from.x - to.x) <= zero_tolerance && std::fabs(from.y - to.y) <= zero_tolerance;
}

void checkProjectDistance(Float64 distance)
{
    if (!std::isfinite(distance))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "projectSpheroid: the distance must be finite, got {}", distance);
    /// A half of the circumference of the sphere.
    constexpr Float64 max_distance = pi * wgs84_mean_radius;
    if (std::fabs(distance) > max_distance)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "projectSpheroid: the distance {} is greater than {}", distance, max_distance);
}


/// Starts the result with the type of the geometry and calls `add_part(part)` for every part of the geometry,
/// which adds the points of the part to the result; the ends of the parts and of the polygons are put after it.
template <typename F>
void rebuildParts(const GeometryView & geometry, Geometry & result, F && add_part)
{
    result.clear(geometry.type);
    const bool has_parts = result.hasParts();
    const bool is_multi_polygon = geometry.type == GeometryType::MultiPolygon;
    bool is_first = true;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (is_multi_polygon && part.starts_polygon && !is_first)
            result.endPolygon();
        add_part(part);
        if (has_parts)
            result.endPart();
        is_first = false;
    }
    if (is_multi_polygon && !is_first)
        result.endPolygon();
}

/// Adds the points that divide the arc from `a` to `b` into 2^`depth` equal parts, without the ends.
/// The depth of the recursion is `depth`, which is not more than 26. The points can be millions, so a point is a step
/// of the count of `checkInterrupt`.
void addArcPoints(const Vec3 & a, const Vec3 & b, size_t depth, Geometry & result)
{
    if (depth == 0)
        return;
    const Vec3 middle = normalized(a + b);
    addArcPoints(a, middle, depth - 1, result);
    checkInterrupt();
    const Point point = toPoint(middle);
    if (!(point == result.points.back()))
        result.add(point);
    addArcPoints(middle, b, depth - 1, result);
}


/// A line for the linear referencing: its points and the lengths of its segments. The line is not empty.
class MeasuredLine
{
public:
    MeasuredLine(Surface surface_, const GeometryView & line, const char * function) : surface(surface_)
    {
        if (line.type != GeometryType::LineString)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: the first argument is not a line", function);

        points.reserve(pointCount(line));
        for (const Part & part : line.parts)
        {
            checkInterrupt();
            for (size_t i = 0; i < part.size; ++i)
            {
                checkInterruptAtStep(i);
                points.push_back(coercePoint(part.data[i]));
            }
        }

        if (points.size() > 1)
        {
            lengths.reserve(points.size() - 1);
            for (size_t i = 1; i < points.size(); ++i)
            {
                /// The distance on the sphere or on the spheroid: from tens to hundreds of nanoseconds.
                checkInterrupt();
                lengths.push_back(distanceBetweenPoints(surface, points[i - 1], points[i]));
                total += lengths.back();
            }
        }
    }

    [[nodiscard]] Float64 length() const { return total; }
    [[nodiscard]] size_t segmentCount() const { return lengths.size(); }
    [[nodiscard]] Float64 segmentLength(size_t segment) const { return lengths[segment]; }
    [[nodiscard]] const Point & point(size_t index) const { return points[index]; }
    [[nodiscard]] const Point & front() const { return points.front(); }
    [[nodiscard]] const Point & back() const { return points.back(); }
    [[nodiscard]] Surface surfaceOf() const { return surface; }

private:
    Surface surface;
    Vector<Point> points;
    Vector<Float64> lengths;
    Float64 total = 0;
};

/// Gives the points of a line at the distances from its start. The distances must not decrease from call to call:
/// the search continues from the segment of the previous point.
class LineWalker
{
public:
    explicit LineWalker(const MeasuredLine & line_) : line(line_) {}

    Point at(Float64 distance)
    {
        if (line.segmentCount() == 0 || !(line.length() > 0))
            return line.front();

        /// The segment where the distance falls. A distance at a vertex is at the start of the next segment,
        /// where the point is the vertex exactly.
        while (segment + 1 < line.segmentCount() && distance >= passed + line.segmentLength(segment))
        {
            checkInterruptAtStep(segment);
            passed += line.segmentLength(segment);
            ++segment;
            is_prepared = false;
        }

        const Float64 offset = std::max(0.0, distance - passed);
        const Point & from = line.point(segment);
        const Point & to = line.point(segment + 1);
        if (offset == 0)
            return from;

        if (line.surfaceOf() == Surface::Spheroid)
        {
            if (!is_prepared)
            {
                GeodesicInverse inverse;
                geodesicInverse(from.x, from.y, to.x, to.y, false, inverse);
                geodesic.emplace(from.x, from.y, inverse.sin_azimuth1, inverse.cos_azimuth1);
                is_prepared = true;
            }
            Float64 longitude = 0;
            Float64 latitude = 0;
            geodesic->position(offset, longitude, latitude);
            return makePoint(longitude, latitude);
        }

        if (!is_prepared)
        {
            start = toVector(from);
            end = toVector(to);
            is_prepared = true;
        }
        return toPoint(pointOnArc(start, end, offset / wgs84_mean_radius));
    }

private:
    const MeasuredLine & line;
    size_t segment = 0;
    /// The length of the line before the segment.
    Float64 passed = 0;
    /// The geodesic of the segment, or its ends on the sphere, are calculated for the first point of the segment.
    bool is_prepared = false;
    std::optional<GeodesicLine> geodesic;
    Vec3 start;
    Vec3 end;
};

void checkFraction(Float64 fraction, const char * function, const char * argument)
{
    if (!(fraction >= 0 && fraction <= 1))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}: the {} argument is not within [0, 1]: {}", function, argument, fraction);
}

/// The point at the fraction of the length of the line. The ends of the line are returned exactly.
Point pointAtFraction(const MeasuredLine & line, Float64 fraction)
{
    if (fraction == 0)
        return line.front();
    if (fraction == 1)
        return line.back();
    LineWalker walker(line);
    return walker.at(fraction * line.length());
}

/// For an empty geometry PostGIS returns NULL before it looks at its type and at the other arguments.

bool lineInterpolatePointOn(Surface surface, const GeometryView & geometry, Float64 fraction, Point & result)
{
    if (isEmpty(geometry))
        return false;
    const MeasuredLine line(surface, geometry, "lineInterpolatePoint");
    checkFraction(fraction, "lineInterpolatePoint", "second");
    result = pointAtFraction(line, fraction);
    return true;
}

bool lineInterpolatePointsOn(Surface surface, const GeometryView & geometry, Float64 fraction, bool repeat, Geometry & result)
{
    result.clear(GeometryType::Point);
    if (isEmpty(geometry))
        return false;
    const MeasuredLine line(surface, geometry, "lineInterpolatePoints");
    checkFraction(fraction, "lineInterpolatePoints", "second");

    if (!repeat || fraction == 0)
    {
        result.add(pointAtFraction(line, fraction));
        return true;
    }

    constexpr Float64 max_count = static_cast<Float64>(max_geography_result_points);
    const Float64 count = std::floor(1.0 / fraction);
    if (!(count <= max_count))
        throw Exception(
            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "lineInterpolatePoints: the fraction {} gives too many points (the limit is {})", fraction, max_count);

    if (count == 1)
    {
        result.add(pointAtFraction(line, fraction));
        return true;
    }

    result.type = GeometryType::MultiPoint;
    LineWalker walker(line);
    const size_t point_count = static_cast<size_t>(count);
    result.points.reserve(point_count);
    for (size_t i = 1; i <= point_count; ++i)
    {
        checkInterrupt();
        result.add(walker.at(std::min(1.0, fraction * static_cast<Float64>(i)) * line.length()));
    }
    return true;
}

std::optional<Float64> lineLocatePointOn(Surface surface, const GeometryView & geometry, const GeometryView & point_geometry)
{
    if (isEmpty(geometry) || isEmpty(point_geometry))
        return std::nullopt;
    const MeasuredLine line(surface, geometry, "lineLocatePoint");
    if (point_geometry.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "lineLocatePoint: the second argument is not a point");
    if (!(line.length() > 0))
        return 0.0;

    Point point;
    for (const Part & part : point_geometry.parts)
        if (part.size != 0)
            point = coercePoint(part.data[0]);
    const Vec3 p = toVector(point);

    /// The nearest point of the line on the sphere: the first one, if there are several.
    Float64 best_squared_chord = std::numeric_limits<Float64>::infinity();
    size_t best_segment = 0;
    Vec3 best_point;
    size_t best_vertex = npos;
    Vec3 previous = toVector(line.point(0));
    for (size_t i = 0; i < line.segmentCount(); ++i)
    {
        checkInterrupt();
        const Vec3 current = toVector(line.point(i + 1));
        Vec3 nearest;
        size_t vertex = npos;
        nearestOnEdge(p, Edge(previous, i, current, i + 1), nearest, vertex);
        const Float64 squared_chord = squaredChord(p, nearest);
        /// By the angles: the chords from a point to the points that are nearly opposite to it are equal.
        if (std::isinf(best_squared_chord)
                ? squared_chord < best_squared_chord
                : isNearerPair(p, nearest, squared_chord, p, best_point, best_squared_chord))
        {
            best_squared_chord = squared_chord;
            best_segment = i;
            best_point = nearest;
            best_vertex = vertex;
        }
        previous = current;
    }

    Float64 length = 0;
    forEachIndexWithInterrupt(0, best_segment, [&](size_t i) { length += line.segmentLength(i); });
    if (best_vertex == best_segment + 1)
        length += line.segmentLength(best_segment);
    else if (best_vertex == npos)
        length += distanceBetweenPoints(surface, line.point(best_segment), toPoint(best_point));

    return std::min(1.0, length / line.length());
}

}

Float64 areaSpheroid(const GeometryView & geometry)
{
    if (geometry.dimension != Dimension::Areal)
        return 0;

    Float64 area = 0;
    bool is_first = true;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        const Float64 ring_area = ringArea(part);
        if (is_first || part.starts_polygon)
            area += ring_area;
        else
            area -= ring_area;
        is_first = false;
    }

    if (area < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The area of the holes of the polygons is greater than the area of the polygons");
    return area;
}

Float64 areaSphere(const GeometryView & geometry)
{
    constexpr Float64 ratio = wgs84_mean_radius / wgs84_equatorial_radius;
    return areaSpheroid(geometry) * (ratio * ratio);
}

Float64 perimeterSpheroid(const GeometryView & geometry)
{
    return geometry.dimension == Dimension::Areal ? lengthOfParts(Surface::Spheroid, geometry) : 0;
}

Float64 perimeterSphere(const GeometryView & geometry)
{
    return geometry.dimension == Dimension::Areal ? lengthOfParts(Surface::Sphere, geometry) : 0;
}

Float64 lengthSpheroid(const GeometryView & geometry)
{
    return geometry.dimension == Dimension::Linear ? lengthOfParts(Surface::Spheroid, geometry) : 0;
}

Float64 lengthSphere(const GeometryView & geometry)
{
    return geometry.dimension == Dimension::Linear ? lengthOfParts(Surface::Sphere, geometry) : 0;
}

std::optional<Float64> azimuthSpheroid(const GeometryView & from, const GeometryView & to)
{
    const std::optional<Point> first = pointArgument(from, "azimuthSpheroid", "first");
    const std::optional<Point> second = pointArgument(to, "azimuthSpheroid", "second");
    const Point p = nonEmptyPoint(first, "azimuthSpheroid", "first");
    const Point q = nonEmptyPoint(second, "azimuthSpheroid", "second");
    if (hasNoDirection(p, q))
        return std::nullopt;

    GeodesicInverse inverse;
    geodesicInverse(p.x, p.y, q.x, q.y, false, inverse);
    Float64 azimuth = geodesicAngleDegrees(inverse.sin_azimuth1, inverse.cos_azimuth1) * radians_per_degree;
    if (azimuth < 0)
        azimuth += 2 * pi;
    return azimuth;
}

void projectSpheroid(const GeometryView & point, Float64 distance, Float64 azimuth, Point & result)
{
    const Point p = nonEmptyPoint(pointArgument(point, "projectSpheroid", "first"), "projectSpheroid", "first");
    checkProjectDistance(distance);
    if (!std::isfinite(azimuth))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "projectSpheroid: the azimuth must be finite, got {}", azimuth);

    if (std::fabs(distance) <= zero_tolerance)
    {
        result = p;
        return;
    }

    /// An azimuth of many turns is reduced to one turn before it is converted to degrees: the conversion of a very large
    /// one overflows to infinity, and the one of a large one loses its precision. `sin` and `cos` reduce it exactly.
    if (std::fabs(azimuth) > 2 * pi)
        azimuth = std::atan2(std::sin(azimuth), std::cos(azimuth));

    Float64 longitude = 0;
    Float64 latitude = 0;
    geodesicDirect(p.x, p.y, azimuth / radians_per_degree, distance, longitude, latitude);
    result = makePoint(longitude, latitude);
}

bool projectSpheroid(const GeometryView & from, const GeometryView & to, Float64 distance, Point & result)
{
    const std::optional<Point> first = pointArgument(from, "projectSpheroid", "first");
    const std::optional<Point> second = pointArgument(to, "projectSpheroid", "second");
    checkProjectDistance(distance);

    /// With no distance PostGIS returns the second point, whatever the first one is: also if it is empty.
    if (std::fabs(distance) <= zero_tolerance)
    {
        if (!second)
            return false;
        result = *second;
        return true;
    }
    const Point p = nonEmptyPoint(first, "projectSpheroid", "first");
    const Point q = nonEmptyPoint(second, "projectSpheroid", "second");
    if (hasNoDirection(p, q))
        return false;

    /// The direction is the one of the geodesic at its start, not at the point from which the distance is counted.
    GeodesicInverse inverse;
    geodesicInverse(p.x, p.y, q.x, q.y, false, inverse);
    const GeodesicLine geodesic(q.x, q.y, inverse.sin_azimuth1, inverse.cos_azimuth1);
    Float64 longitude = 0;
    Float64 latitude = 0;
    geodesic.position(distance, longitude, latitude);
    result = makePoint(longitude, latitude);
    return true;
}

void segmentizeSphere(const GeometryView & geometry, Float64 max_segment_length, Geometry & result)
{
    const GeographyInput input(geometry);

    /// Points have no segments, and PostGIS does not look at the length for them and for the empty geometries.
    if (geometry.dimension == Dimension::Pointlike || isEmpty(geometry))
    {
        result.assign(input.view());
        return;
    }

    if (max_segment_length <= 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The maximum length of a segment must be positive, got {}", max_segment_length);

    rebuildParts(input.view(), result, [&](const Part & part)
    {
        if (part.size == 0)
            return;

        result.add(part.data[0]);
        Vec3 previous = toVector(part.data[0]);
        for (size_t i = 1; i < part.size; ++i)
        {
            checkInterrupt();
            const Point & to = part.data[i];
            /// PostGIS skips a point that is equal to the previous one, but a line of two points keeps both.
            if (part.size > 2 && to == part.data[i - 1])
                continue;

            const Vec3 current = toVector(to);
            const Float64 length = angleBetween(previous, current) * wgs84_mean_radius;
            /// Not for NaN: then nothing is divided.
            if (length > max_segment_length)
            {
                /// The middle of an edge between antipodal points is not defined.
                if (squaredNorm(previous + current) < 1e-24)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "An edge between antipodal points ({}, {}) and ({}, {}) cannot be divided",
                        part.data[i - 1].x, part.data[i - 1].y, to.x, to.y);

                /// The number of the pieces is checked after every doubling, so it is not more than twice the limit,
                /// and the depth is not more than 24, however small the length of a segment is.
                size_t depth = 0;
                UInt64 count = 1;
                Float64 piece = length;
                while (piece > max_segment_length)
                {
                    ++depth;
                    count *= 2;
                    piece /= 2;
                    if (result.points.size() + count > max_geography_result_points)
                        throw Exception(
                            ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                            "Too many points are needed to make the segments not longer than {}: the maximum is {}",
                            max_segment_length, max_geography_result_points);
                }
                addArcPoints(previous, current, depth, result);
            }

            if (part.size == 2 || !(to == result.points.back()))
                result.add(to);
            previous = current;
        }
    });
}

bool lineInterpolatePointSpheroid(const GeometryView & line, Float64 fraction, Point & result)
{
    return lineInterpolatePointOn(Surface::Spheroid, line, fraction, result);
}

bool lineInterpolatePointSphere(const GeometryView & line, Float64 fraction, Point & result)
{
    return lineInterpolatePointOn(Surface::Sphere, line, fraction, result);
}

bool lineInterpolatePointsSpheroid(const GeometryView & line, Float64 fraction, bool repeat, Geometry & result)
{
    return lineInterpolatePointsOn(Surface::Spheroid, line, fraction, repeat, result);
}

bool lineInterpolatePointsSphere(const GeometryView & line, Float64 fraction, bool repeat, Geometry & result)
{
    return lineInterpolatePointsOn(Surface::Sphere, line, fraction, repeat, result);
}

std::optional<Float64> lineLocatePointSpheroid(const GeometryView & line, const GeometryView & point)
{
    return lineLocatePointOn(Surface::Spheroid, line, point);
}

std::optional<Float64> lineLocatePointSphere(const GeometryView & line, const GeometryView & point)
{
    return lineLocatePointOn(Surface::Sphere, line, point);
}

bool lineSubstringSpheroid(const GeometryView & geometry, Float64 from, Float64 to, Geometry & result)
{
    result.clear(GeometryType::LineString);
    if (isEmpty(geometry))
        return false;
    const MeasuredLine line(Surface::Spheroid, geometry, "lineSubstring");
    checkFraction(from, "lineSubstring", "second");
    checkFraction(to, "lineSubstring", "third");
    if (from > to)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "lineSubstring: the second argument must not be greater than the third one");

    if (from == to || !(line.length() > 0))
    {
        result.type = GeometryType::Point;
        result.add(pointAtFraction(line, from));
        return true;
    }

    const Float64 from_distance = from * line.length();
    const Float64 to_distance = to * line.length();

    LineWalker walker(line);
    result.add(from == 0 ? line.front() : walker.at(from_distance));

    /// The vertices that are between the ends.
    Float64 passed = 0;
    for (size_t i = 0; i < line.segmentCount(); ++i)
    {
        checkInterruptAtStep(i);
        passed += line.segmentLength(i);
        if (passed >= to_distance)
            break;
        if (passed > from_distance && !(line.point(i + 1) == result.points.back()))
            result.add(line.point(i + 1));
    }

    const Point end = to == 1 ? line.back() : walker.at(to_distance);
    if (!(end == result.points.back()))
        result.add(end);

    if (result.points.size() == 1)
        result.type = GeometryType::Point;
    return true;
}

}

}
