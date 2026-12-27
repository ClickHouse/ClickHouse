#include <Common/Geometry/Accessors.h>

#include <Common/Exception.h>
#include <Common/Geometry/Envelope.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <iterator>

#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace Geo
{

namespace
{

bool isPolygonType(GeometryType type)
{
    return type == GeometryType::Polygon || type == GeometryType::Ring || type == GeometryType::Box;
}

/// The rings of a geometry that is one polygon; none if it has no points.
std::span<const Part> ringsOfPolygon(const GeometryView & geometry)
{
    return isEmpty(geometry) ? std::span<const Part>() : geometry.parts;
}

/// The order of the coordinates for sorting: NaN is equal to NaN and greater than every number,
/// so that the comparison is a strict weak ordering for any input.
int compareCoordinate(Float64 a, Float64 b)
{
    const bool a_nan = std::isnan(a);
    const bool b_nan = std::isnan(b);
    if (a_nan || b_nan)
        return static_cast<int>(a_nan) - static_cast<int>(b_nan);
    return a < b ? -1 : (a > b ? 1 : 0);
}

int comparePoints(const Point & a, const Point & b)
{
    const int by_x = compareCoordinate(a.x, b.x);
    return by_x ? by_x : compareCoordinate(a.y, b.y);
}

void addPolygonRings(Geometry & result, std::span<const Part> rings)
{
    for (const Part & ring : rings)
    {
        checkInterrupt();
        result.addPart(ring.points());
    }
}

void appendPath(Vector<Int64> & paths, std::initializer_list<size_t> indexes)
{
    for (size_t index : indexes)
        paths.push_back(static_cast<Int64>(index));
}

/// The memory of the elements of a dump at once: the arrays of a geometry of tens of millions of points are gigabytes,
/// and an array that grows is copied to its new memory again and again.
void reserveElements(GeometryDump & result, size_t count)
{
    reserveWithInterrupt(result.geometries, count);
    result.paths.reserve(count * result.path_length);
}

void reserveElements(PointDump & result, size_t count)
{
    result.points.reserve(count * result.points_per_element);
    result.paths.reserve(count * result.path_length);
}

}

std::string_view geometryTypeName(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point: return "POINT";
        case GeometryType::MultiPoint: return "MULTIPOINT";
        case GeometryType::LineString: return "LINESTRING";
        case GeometryType::MultiLineString: return "MULTILINESTRING";
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon: return "POLYGON";
        case GeometryType::MultiPolygon: return "MULTIPOLYGON";
    }
    return "";
}

std::string_view geometryTypeNameST(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point: return "ST_Point";
        case GeometryType::MultiPoint: return "ST_MultiPoint";
        case GeometryType::LineString: return "ST_LineString";
        case GeometryType::MultiLineString: return "ST_MultiLineString";
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon: return "ST_Polygon";
        case GeometryType::MultiPolygon: return "ST_MultiPolygon";
    }
    return "";
}

void geometryType(const GeometryView & geometry, String & result)
{
    result = geometryTypeName(geometry.type);
}

void geometryTypeST(const GeometryView & geometry, String & result)
{
    result = geometryTypeNameST(geometry.type);
}

Int64 topologicalDimension(const GeometryView & geometry)
{
    switch (dimensionOf(geometry.type))
    {
        case Dimension::Pointlike: return 0;
        case Dimension::Linear: return 1;
        case Dimension::Areal: return 2;
    }
    return 0;
}

Int64 coordDim(const GeometryView &)
{
    return 2;
}

UInt64 nPoints(const GeometryView & geometry)
{
    return pointCount(geometry);
}

std::optional<UInt64> numPoints(const GeometryView & geometry)
{
    if (geometry.type != GeometryType::LineString)
        return std::nullopt;
    return pointCount(geometry);
}

size_t elementCount(const GeometryView & geometry)
{
    switch (geometry.type)
    {
        case GeometryType::MultiPoint:
            return pointCount(geometry);
        case GeometryType::MultiLineString:
            return geometry.parts.size();
        case GeometryType::MultiPolygon:
        {
            size_t count = 0;
            forEachPolygon(geometry, [&](std::span<const Part>)
            {
                checkInterrupt();
                ++count;
            });
            return count;
        }
        default:
            return isEmpty(geometry) ? 0 : 1;
    }
}

UInt64 numGeometries(const GeometryView & geometry)
{
    if (isEmpty(geometry))
        return 0;
    return elementCount(geometry);
}

bool geometryN(const GeometryView & geometry, Int64 n, Geometry & result)
{
    if (n < 1 || isEmpty(geometry))
        return false;
    const size_t index = static_cast<size_t>(n) - 1;

    switch (geometry.type)
    {
        case GeometryType::MultiPoint:
        {
            size_t skipped = 0;
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (index - skipped < part.size)
                {
                    result.clear(GeometryType::Point);
                    result.add(part.data[index - skipped]);
                    return true;
                }
                skipped += part.size;
            }
            return false;
        }
        case GeometryType::MultiLineString:
            if (index >= geometry.parts.size())
                return false;
            result.clear(GeometryType::LineString);
            result.add(geometry.parts[index].points());
            return true;
        case GeometryType::MultiPolygon:
        {
            bool found = false;
            size_t polygon = 0;
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                checkInterrupt();
                if (polygon == index)
                {
                    result.clear(GeometryType::Polygon);
                    addPolygonRings(result, rings);
                    found = true;
                }
                ++polygon;
            });
            return found;
        }
        default:
            if (index != 0)
                return false;
            result.assign(geometry);
            return true;
    }
}

std::optional<UInt64> numInteriorRings(const GeometryView & geometry)
{
    if (!isPolygonType(geometry.type))
        return std::nullopt;
    const size_t rings = ringsOfPolygon(geometry).size();
    return rings ? rings - 1 : 0;
}

UInt64 nRings(const GeometryView & geometry)
{
    if (dimensionOf(geometry.type) != Dimension::Areal)
        return 0;
    size_t count = 0;
    forEachPolygon(geometry, [&](std::span<const Part> rings)
    {
        checkInterrupt();
        count += rings.size();
    });
    return count;
}

bool startPoint(const GeometryView & geometry, Point & result)
{
    if (geometry.parts.empty() || geometry.parts[0].size == 0)
        return false;
    result = geometry.parts[0].data[0];
    return true;
}

bool endPoint(const GeometryView & geometry, Point & result)
{
    if (geometry.type != GeometryType::LineString || geometry.parts.empty() || geometry.parts.back().size == 0)
        return false;
    const Part & part = geometry.parts.back();
    result = part.data[part.size - 1];
    return true;
}

bool pointN(const GeometryView & geometry, Int64 n, Point & result)
{
    if (geometry.type != GeometryType::LineString || geometry.parts.empty() || n == 0)
        return false;
    const Part & part = geometry.parts[0];
    /// The comparisons are written so that nothing overflows for any `n`.
    if (n > 0)
    {
        if (static_cast<UInt64>(n) > part.size)
            return false;
        result = part.data[static_cast<size_t>(n) - 1];
        return true;
    }
    const UInt64 from_end = static_cast<UInt64>(-(n + 1)) + 1;
    if (from_end > part.size)
        return false;
    result = part.data[part.size - from_end];
    return true;
}

void addClosed(Geometry & result, PointsView ring)
{
    result.add(ring);
    if (ring.size() > 1 && !(ring.front() == ring.back()))
        result.add(ring.front());
}

bool exteriorRing(const GeometryView & geometry, Geometry & result)
{
    if (!isPolygonType(geometry.type))
        return false;
    result.clear(GeometryType::LineString);
    const auto rings = ringsOfPolygon(geometry);
    if (!rings.empty())
        addClosed(result, rings[0].points());
    return true;
}

bool interiorRingN(const GeometryView & geometry, Int64 n, Geometry & result)
{
    if (!isPolygonType(geometry.type) || n < 1)
        return false;
    const auto rings = ringsOfPolygon(geometry);
    if (static_cast<UInt64>(n) >= rings.size())
        return false;
    result.clear(GeometryType::LineString);
    addClosed(result, rings[static_cast<size_t>(n)].points());
    return true;
}

bool isClosed(const GeometryView & geometry)
{
    if (isEmpty(geometry))
        return false;

    switch (geometry.type)
    {
        case GeometryType::LineString:
        case GeometryType::MultiLineString:
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size == 0 || !(part.data[0] == part.data[part.size - 1]))
                    return false;
            }
            return true;
        case GeometryType::MultiPolygon:
        {
            bool closed = true;
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                checkInterrupt();
                closed = closed && !rings.empty();
            });
            return closed;
        }
        default:
            return true;
    }
}

bool isCollection(const GeometryView & geometry)
{
    return geometry.type == GeometryType::MultiPoint || geometry.type == GeometryType::MultiLineString
        || geometry.type == GeometryType::MultiPolygon;
}

std::optional<Float64> pointX(const GeometryView & geometry)
{
    if (geometry.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument must be a Point, got {}", geometryTypeName(geometry.type));
    if (isEmpty(geometry))
        return std::nullopt;
    return geometry.parts[0].data[0].x;
}

std::optional<Float64> pointY(const GeometryView & geometry)
{
    if (geometry.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument must be a Point, got {}", geometryTypeName(geometry.type));
    if (isEmpty(geometry))
        return std::nullopt;
    return geometry.parts[0].data[0].y;
}

bool boundingBox(const GeometryView & geometry, Box & box)
{
    if (isEmpty(geometry))
        return false;
    /// The marks of the first rings of a polygon are not needed for a geometry that is one polygon.
    if (geometry.type == GeometryType::MultiPolygon || dimensionOf(geometry.type) != Dimension::Areal)
    {
        box = envelope(GeometryView{dimensionOf(geometry.type), geometry.parts, geometry.type});
        return true;
    }
    /// One polygon: the box of its exterior ring; of the holes if the exterior ring has no points.
    if (geometry.parts[0].size != 0)
    {
        box = envelope(geometry.parts[0].points());
        return true;
    }
    bool initialized = false;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        if (part.size == 0)
            continue;
        const Box part_box = envelope(part.points());
        if (initialized)
            expand(box, part_box);
        else
            box = part_box;
        initialized = true;
    }
    return true;
}

std::optional<Float64> xMin(const GeometryView & geometry)
{
    Box box;
    if (!boundingBox(geometry, box))
        return std::nullopt;
    return box.min_corner.x;
}

std::optional<Float64> xMax(const GeometryView & geometry)
{
    Box box;
    if (!boundingBox(geometry, box))
        return std::nullopt;
    return box.max_corner.x;
}

std::optional<Float64> yMin(const GeometryView & geometry)
{
    Box box;
    if (!boundingBox(geometry, box))
        return std::nullopt;
    return box.min_corner.y;
}

std::optional<Float64> yMax(const GeometryView & geometry)
{
    Box box;
    if (!boundingBox(geometry, box))
        return std::nullopt;
    return box.max_corner.y;
}

void boxToGeometry(const Box & box, Geometry & result)
{
    const Point & min = box.min_corner;
    const Point & max = box.max_corner;
    if (min.x == max.x && min.y == max.y)
    {
        result.clear(GeometryType::Point);
        result.add(min);
    }
    else if (min.x == max.x || min.y == max.y)
    {
        result.clear(GeometryType::LineString);
        result.add(min);
        result.add(max);
    }
    else
    {
        result.clear(GeometryType::Polygon);
        result.add(min.x, min.y);
        result.add(min.x, max.y);
        result.add(max.x, max.y);
        result.add(max.x, min.y);
        result.add(min.x, min.y);
        result.endPart();
    }
}

void envelopeAsGeometry(const GeometryView & geometry, Geometry & result)
{
    Box box;
    if (!boundingBox(geometry, box))
    {
        result.assign(geometry);
        return;
    }
    boxToGeometry(box, result);
}

bool extentAsGeometry(std::span<const GeometryView> geometries, Geometry & result)
{
    Box extent;
    bool has_points = false;
    for (const GeometryView & geometry : geometries)
    {
        checkInterrupt();
        Box box;
        if (!boundingBox(geometry, box))
            continue;
        if (!has_points)
        {
            extent = box;
            has_points = true;
            continue;
        }
        extent.min_corner.x = std::min(extent.min_corner.x, box.min_corner.x);
        extent.min_corner.y = std::min(extent.min_corner.y, box.min_corner.y);
        extent.max_corner.x = std::max(extent.max_corner.x, box.max_corner.x);
        extent.max_corner.y = std::max(extent.max_corner.y, box.max_corner.y);
    }
    if (!has_points)
        return false;
    boxToGeometry(extent, result);
    return true;
}

void boundingDiagonal(const GeometryView & geometry, Geometry & result)
{
    result.clear(GeometryType::LineString);
    Box box;
    if (!boundingBox(geometry, box))
        return;
    result.add(box.min_corner);
    result.add(box.max_corner);
}

void boundingDiagonalFits(const GeometryView & geometry, bool, Geometry & result)
{
    boundingDiagonal(geometry, result);
}

void expandedEnvelopeXY(const GeometryView & geometry, Float64 dx, Float64 dy, Geometry & result)
{
    Box box;
    if (!boundingBox(geometry, box))
    {
        result.assign(geometry);
        return;
    }
    const Float64 xmin = box.min_corner.x - dx;
    const Float64 ymin = box.min_corner.y - dy;
    const Float64 xmax = box.max_corner.x + dx;
    const Float64 ymax = box.max_corner.y + dy;
    result.clear(GeometryType::Polygon);
    result.add(xmin, ymin);
    result.add(xmin, ymax);
    result.add(xmax, ymax);
    result.add(xmax, ymin);
    result.add(xmin, ymin);
    result.endPart();
}

void expandedEnvelope(const GeometryView & geometry, Float64 units, Geometry & result)
{
    expandedEnvelopeXY(geometry, units, units, result);
}

void points(const GeometryView & geometry, Geometry & result)
{
    result.clear(GeometryType::MultiPoint);
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        result.add(part.points());
    }
}

void boundary(const GeometryView & geometry, Geometry & result)
{
    switch (geometry.type)
    {
        case GeometryType::Point:
            result.clear(GeometryType::Point);
            return;

        case GeometryType::MultiPoint:
            result.clear(GeometryType::MultiPoint);
            return;

        case GeometryType::LineString:
        {
            result.clear(GeometryType::MultiPoint);
            if (geometry.parts.empty() || geometry.parts[0].size == 0)
                return;
            const Part & line = geometry.parts[0];
            if (line.data[0] == line.data[line.size - 1])
                return;
            result.add(line.data[0]);
            result.add(line.data[line.size - 1]);
            return;
        }

        case GeometryType::MultiLineString:
        {
            /// The ends of the lines with their numbers, sorted by the point: the points that occur an odd number
            /// of times are the boundary, and they go to the result in the order of their first occurrence.
            struct End
            {
                Point point;
                size_t number;
            };
            Vector<End> ends;
            ends.reserve(geometry.parts.size() * 2);
            for (const Part & line : geometry.parts)
            {
                checkInterrupt();
                if (line.size == 0)
                    continue;
                ends.push_back(End{line.data[0], ends.size()});
                ends.push_back(End{line.data[line.size - 1], ends.size()});
            }
            /// No two ends are equivalent, because their numbers are different: the order is the one of `std::sort`.
            interruptibleSort(ends.begin(), ends.end(), [](const End & a, const End & b)
            {
                const int by_point = comparePoints(a.point, b.point);
                return by_point ? by_point < 0 : a.number < b.number;
            });

            /// The first occurrences of the points of the boundary, then in the order of the lines.
            Vector<size_t> numbers;
            for (size_t begin = 0; begin < ends.size();)
            {
                size_t end = begin + 1;
                while (end < ends.size() && comparePoints(ends[begin].point, ends[end].point) == 0)
                    ++end;
                checkInterrupt(end - begin);
                if ((end - begin) % 2 == 1)
                    numbers.push_back(ends[begin].number);
                begin = end;
            }
            interruptibleSort(numbers.begin(), numbers.end(), [](size_t a, size_t b) { return a < b; });

            result.clear(GeometryType::MultiPoint);
            size_t number = 0;
            size_t next = 0;
            for (const Part & line : geometry.parts)
            {
                checkInterrupt();
                if (line.size == 0)
                    continue;
                for (const Point * point : {&line.data[0], &line.data[line.size - 1]})
                {
                    if (next < numbers.size() && numbers[next] == number)
                    {
                        result.add(*point);
                        ++next;
                    }
                    ++number;
                }
            }
            return;
        }

        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
        case GeometryType::MultiPolygon:
        {
            result.clear(GeometryType::MultiLineString);
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                for (const Part & ring : rings)
                {
                    checkInterrupt();
                    addClosed(result, ring.points());
                    result.endPart();
                }
            });
            result.unwrapSingle();
            return;
        }
    }
}

Float64 ringSignedArea2(PointsView ring)
{
    if (ring.size() < 3)
        return 0;
    /// The sum of the triangles of the fan from the first point: the coordinates are taken relative to it,
    /// so that the result does not lose precision far from the origin.
    const Point * const points = ring.data();
    const Point origin = points[0];
    Float64 sum = 0;
    /// The additions are done in the order of the points, block by block, with a look at the query between the blocks.
    forEachIndexWithInterrupt(1, ring.size() - 1, [&](size_t i)
    {
        const Float64 ax = points[i].x - origin.x;
        const Float64 ay = points[i].y - origin.y;
        const Float64 bx = points[i + 1].x - origin.x;
        const Float64 by = points[i + 1].y - origin.y;
        sum += ay * bx - ax * by;
    });
    return sum;
}

bool isPolygonCW(const GeometryView & geometry)
{
    if (dimensionOf(geometry.type) != Dimension::Areal)
        return true;
    bool res = true;
    forEachPolygon(geometry, [&](std::span<const Part> rings)
    {
        for (size_t i = 0; i < rings.size(); ++i)
        {
            checkInterrupt();
            if (isRingClockwise(rings[i].points()) != (i == 0))
                res = false;
        }
    });
    return res;
}

bool isPolygonCCW(const GeometryView & geometry)
{
    if (dimensionOf(geometry.type) != Dimension::Areal)
        return true;
    bool res = true;
    forEachPolygon(geometry, [&](std::span<const Part> rings)
    {
        for (size_t i = 0; i < rings.size(); ++i)
        {
            checkInterrupt();
            if (isRingClockwise(rings[i].points()) != (i != 0))
                res = false;
        }
    });
    return res;
}

namespace
{

/// The coordinates as they are stored: 0 and -0 are different points for `ST_OrderingEquals`.
bool sameBits(const Point & a, const Point & b)
{
    return std::bit_cast<UInt64>(a.x) == std::bit_cast<UInt64>(b.x) && std::bit_cast<UInt64>(a.y) == std::bit_cast<UInt64>(b.y);
}

bool samePoints(PointsView a, PointsView b)
{
    if (a.size() != b.size())
        return false;
    for (size_t i = 0; i < a.size(); ++i)
    {
        checkInterruptAtStep(i);
        if (!sameBits(a[i], b[i]))
            return false;
    }
    return true;
}

/// The same lines or rings, the empty ones too, in the same order.
bool sameParts(std::span<const Part> a, std::span<const Part> b)
{
    if (a.size() != b.size())
        return false;
    for (size_t i = 0; i < a.size(); ++i)
    {
        checkInterrupt();
        if (!samePoints(a[i].points(), b[i].points()))
            return false;
    }
    return true;
}

/// The points of all parts are the same sequence, however they are split into parts: the points of a `MultiPoint`
/// can be given as one part or as a part for every point.
bool sameSequence(std::span<const Part> a, std::span<const Part> b)
{
    size_t part_a = 0;
    size_t offset_a = 0;
    size_t part_b = 0;
    size_t offset_b = 0;
    size_t step = 0;
    while (true)
    {
        checkInterruptAtStep(step);
        ++step;
        while (part_a < a.size() && offset_a == a[part_a].size)
        {
            ++part_a;
            offset_a = 0;
        }
        while (part_b < b.size() && offset_b == b[part_b].size)
        {
            ++part_b;
            offset_b = 0;
        }
        if (part_a == a.size() || part_b == b.size())
            return part_a == a.size() && part_b == b.size();
        if (!sameBits(a[part_a].data[offset_a], b[part_b].data[offset_b]))
            return false;
        ++offset_a;
        ++offset_b;
    }
}

/// The rings of the polygon of a `MultiPolygon` that begins at the part `begin`, which is moved to the next polygon.
/// A polygon without points has no rings, as in `forEachPolygon`.
std::span<const Part> takePolygon(std::span<const Part> parts, size_t & begin)
{
    size_t end = begin + 1;
    while (end < parts.size() && !parts[end].starts_polygon)
        ++end;

    size_t point_count = 0;
    for (size_t i = begin; i < end; ++i)
        point_count += parts[i].size;
    /// A polygon can have millions of holes.
    checkInterruptAfterPass(end - begin);

    const std::span<const Part> rings = point_count ? parts.subspan(begin, end - begin) : std::span<const Part>();
    begin = end;
    return rings;
}

}

bool orderingEquals(const GeometryView & first, const GeometryView & second)
{
    /// `Ring` and `Box` are polygons of one ring.
    const GeometryType type = isPolygonType(first.type) ? GeometryType::Polygon : first.type;
    if (type != (isPolygonType(second.type) ? GeometryType::Polygon : second.type))
        return false;

    switch (type)
    {
        case GeometryType::MultiLineString:
            return sameParts(first.parts, second.parts);
        case GeometryType::Polygon:
            return sameParts(ringsOfPolygon(first), ringsOfPolygon(second));
        case GeometryType::MultiPolygon:
        {
            size_t begin_first = 0;
            size_t begin_second = 0;
            while (begin_first < first.parts.size() && begin_second < second.parts.size())
            {
                checkInterrupt();
                if (!sameParts(takePolygon(first.parts, begin_first), takePolygon(second.parts, begin_second)))
                    return false;
            }
            return begin_first == first.parts.size() && begin_second == second.parts.size();
        }
        default:
            return sameSequence(first.parts, second.parts);
    }
}

namespace
{

void summaryOfPolygon(std::span<const Part> rings, String & result)
{
    const char * ending = rings.size() == 1 ? ":" : (rings.empty() ? "s" : "s:");
    fmt::format_to(std::back_inserter(result), "Polygon[] with {} ring{}", rings.size(), ending);
    for (size_t i = 0; i < rings.size(); ++i)
    {
        checkInterrupt();
        fmt::format_to(std::back_inserter(result), "\n   ring {} has {} points", i, rings[i].size);
    }
}

void summaryOfElements(std::string_view name, size_t count, String & result)
{
    fmt::format_to(std::back_inserter(result), "{}[] with {} element{}", name, count, count == 1 ? ":" : (count == 0 ? "s" : "s:"));
}

}

void summary(const GeometryView & geometry, String & result)
{
    result.clear();
    switch (geometry.type)
    {
        case GeometryType::Point:
            result += "Point[]";
            return;
        case GeometryType::MultiPoint:
        {
            const size_t count = pointCount(geometry);
            summaryOfElements("MultiPoint", count, result);
            for (size_t i = 0; i < count; ++i)
            {
                checkInterruptAtStep(i);
                result += "\n  Point[]";
            }
            return;
        }
        case GeometryType::LineString:
            fmt::format_to(std::back_inserter(result), "LineString[] with {} points", pointCount(geometry));
            return;
        case GeometryType::MultiLineString:
            summaryOfElements("MultiLineString", geometry.parts.size(), result);
            for (const Part & line : geometry.parts)
            {
                checkInterrupt();
                fmt::format_to(std::back_inserter(result), "\n  LineString[] with {} points", line.size);
            }
            return;
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
            summaryOfPolygon(ringsOfPolygon(geometry), result);
            return;
        case GeometryType::MultiPolygon:
            summaryOfElements("MultiPolygon", elementCount(geometry), result);
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                checkInterrupt();
                result += "\n  ";
                summaryOfPolygon(rings, result);
            });
            return;
    }
}

void dump(const GeometryView & geometry, GeometryDump & result)
{
    /// A multi-geometry without points has no elements for PostGIS, even if it has empty ones.
    if (isEmpty(geometry))
    {
        result.clear(isCollection(geometry) ? 1 : 0);
        return;
    }

    switch (geometry.type)
    {
        case GeometryType::MultiPoint:
        {
            result.clear(1);
            reserveElements(result, pointCount(geometry));
            size_t index = 0;
            for (const Part & part : geometry.parts)
            {
                for (size_t i = 0; i < part.size; ++i)
                {
                    /// Every element is a geometry with its own memory.
                    checkInterrupt();
                    Geometry & element = result.next();
                    element.clear(GeometryType::Point);
                    element.add(part.data[i]);
                    ++index;
                    appendPath(result.paths, {index});
                }
            }
            return;
        }
        case GeometryType::MultiLineString:
        {
            result.clear(1);
            reserveElements(result, geometry.parts.size());
            size_t index = 0;
            for (const Part & line : geometry.parts)
            {
                checkInterrupt();
                Geometry & element = result.next();
                element.clear(GeometryType::LineString);
                element.add(line.points());
                ++index;
                appendPath(result.paths, {index});
            }
            return;
        }
        case GeometryType::MultiPolygon:
        {
            result.clear(1);
            reserveElements(result, elementCount(geometry));
            size_t index = 0;
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                checkInterrupt();
                Geometry & element = result.next();
                element.clear(GeometryType::Polygon);
                addPolygonRings(element, rings);
                ++index;
                appendPath(result.paths, {index});
            });
            return;
        }
        default:
            result.clear(0);
            result.next().assign(geometry);
            return;
    }
}

void dumpPoints(const GeometryView & geometry, PointDump & result)
{
    switch (geometry.type)
    {
        case GeometryType::Point:
        case GeometryType::LineString:
        {
            result.clear(1, 1);
            reserveElements(result, pointCount(geometry));
            size_t index = 0;
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    result.points.push_back(part.data[i]);
                    ++index;
                    appendPath(result.paths, {index});
                }
            }
            return;
        }
        case GeometryType::MultiPoint:
        {
            result.clear(1, 2);
            reserveElements(result, pointCount(geometry));
            size_t index = 0;
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                for (size_t i = 0; i < part.size; ++i)
                {
                    checkInterruptAtStep(i);
                    result.points.push_back(part.data[i]);
                    ++index;
                    appendPath(result.paths, {index, 1});
                }
            }
            return;
        }
        case GeometryType::MultiLineString:
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
        {
            result.clear(1, 2);
            reserveElements(result, pointCount(geometry));
            const auto parts = geometry.type == GeometryType::MultiLineString ? geometry.parts : ringsOfPolygon(geometry);
            for (size_t part = 0; part < parts.size(); ++part)
            {
                checkInterrupt();
                for (size_t i = 0; i < parts[part].size; ++i)
                {
                    checkInterruptAtStep(i);
                    result.points.push_back(parts[part].data[i]);
                    appendPath(result.paths, {part + 1, i + 1});
                }
            }
            return;
        }
        case GeometryType::MultiPolygon:
        {
            result.clear(1, 3);
            reserveElements(result, pointCount(geometry));
            size_t polygon = 0;
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                ++polygon;
                for (size_t ring = 0; ring < rings.size(); ++ring)
                {
                    checkInterrupt();
                    for (size_t i = 0; i < rings[ring].size; ++i)
                    {
                        checkInterruptAtStep(i);
                        result.points.push_back(rings[ring].data[i]);
                        appendPath(result.paths, {polygon, ring + 1, i + 1});
                    }
                }
            });
            return;
        }
    }
}

void dumpRings(const GeometryView & geometry, GeometryDump & result)
{
    if (!isPolygonType(geometry.type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument must be a Polygon, got {}", geometryTypeName(geometry.type));

    result.clear(1);
    const auto rings = ringsOfPolygon(geometry);
    reserveElements(result, rings.size());
    for (size_t i = 0; i < rings.size(); ++i)
    {
        checkInterrupt();
        Geometry & element = result.next();
        element.clear(GeometryType::Polygon);
        element.addPart(rings[i].points());
        appendPath(result.paths, {i});
    }
}

namespace
{

/// The segments of a line or of a ring (with the closing segment if the ring is not closed):
/// not more of them than the points.
template <typename AddPath>
void dumpSegmentsOfPart(const Part & part, bool is_ring, PointDump & result, AddPath && add_path)
{
    /// A geometry can have millions of lines or rings: one of them is a step.
    checkInterrupt();
    size_t index = 0;
    for (size_t i = 1; i < part.size; ++i)
    {
        checkInterruptAtStep(i);
        result.points.push_back(part.data[i - 1]);
        result.points.push_back(part.data[i]);
        ++index;
        add_path(index);
    }
    if (is_ring && part.size > 1 && !(part.data[0] == part.data[part.size - 1]))
    {
        result.points.push_back(part.data[part.size - 1]);
        result.points.push_back(part.data[0]);
        ++index;
        add_path(index);
    }
}

}

void dumpSegments(const GeometryView & geometry, PointDump & result)
{
    switch (geometry.type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
            result.clear(2, geometry.type == GeometryType::Point ? 1 : 2);
            return;
        case GeometryType::LineString:
            result.clear(2, 1);
            reserveElements(result, pointCount(geometry));
            for (const Part & part : geometry.parts)
                dumpSegmentsOfPart(part, false, result, [&](size_t segment) { appendPath(result.paths, {segment}); });
            return;
        case GeometryType::MultiLineString:
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
        {
            result.clear(2, 2);
            reserveElements(result, pointCount(geometry));
            const bool is_ring = geometry.type != GeometryType::MultiLineString;
            const auto parts = is_ring ? ringsOfPolygon(geometry) : geometry.parts;
            for (size_t part = 0; part < parts.size(); ++part)
                dumpSegmentsOfPart(parts[part], is_ring, result,
                    [&](size_t segment) { appendPath(result.paths, {part + 1, segment}); });
            return;
        }
        case GeometryType::MultiPolygon:
        {
            result.clear(2, 3);
            reserveElements(result, pointCount(geometry));
            size_t polygon = 0;
            forEachPolygon(geometry, [&](std::span<const Part> rings)
            {
                ++polygon;
                for (size_t ring = 0; ring < rings.size(); ++ring)
                    dumpSegmentsOfPart(rings[ring], true, result,
                        [&](size_t segment) { appendPath(result.paths, {polygon, ring + 1, segment}); });
            });
            return;
        }
    }
}

void dumpAsArray(const GeometryView & geometry, Vector<Geometry> & result)
{
    GeometryDump elements;
    dump(geometry, elements);
    elements.geometries.resize(elements.size);
    result = std::move(elements.geometries);
}

void dumpPointsAsArray(const GeometryView & geometry, Vector<Geometry> & result)
{
    PointDump elements;
    dumpPoints(geometry, elements);

    result.clear();
    result.reserve(elements.points.size());
    for (const Point & point : elements.points)
    {
        /// Every element is a geometry with its own memory.
        checkInterrupt();
        Geometry & element = result.emplace_back();
        element.clear(GeometryType::Point);
        element.add(point);
    }
}

void dumpRingsAsArray(const GeometryView & geometry, Vector<Geometry> & result)
{
    GeometryDump elements;
    dumpRings(geometry, elements);
    elements.geometries.resize(elements.size);
    result = std::move(elements.geometries);
}

void dumpSegmentsAsArray(const GeometryView & geometry, Vector<Geometry> & result)
{
    PointDump elements;
    dumpSegments(geometry, elements);

    result.clear();
    result.reserve(elements.size());
    for (size_t i = 0; i < elements.size(); ++i)
    {
        checkInterrupt();
        Geometry & element = result.emplace_back();
        element.clear(GeometryType::LineString);
        element.add(elements.points[i * 2]);
        element.add(elements.points[i * 2 + 1]);
    }
}

}

}
