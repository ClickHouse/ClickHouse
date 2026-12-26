#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <span>
#include <type_traits>
#include <variant>

/** Geometry types and algorithms for the geometry functions, polygon dictionaries and geo formats.
  *
  * Coordinates are `Float64`. A point is a pair `(x, y)`; in the spherical and geographic coordinate systems
  * `x` is the longitude and `y` is the latitude, both in degrees.
  *
  * Geometries are passed to algorithms as `GeometryView`: a list of parts (point sets, lines or rings) that
  * refers to points stored elsewhere, so an algorithm can read the points of a column, of the owning types below,
  * or of any other contiguous storage, without conversion.
  *
  * The conventions follow OGC Simple Features, as Boost.Geometry does, whose results the algorithms reproduce:
  * - a ring is closed (its last point repeats the first one);
  * - the exterior ring of a polygon is clockwise and the interior rings (holes) are counterclockwise.
  * Rings that do not follow them are brought to this form by `correct`.
  */

namespace DB::Geo
{

/// Coordinate systems. An algorithm takes one of these types as a template argument.

/// The plane. Edges are straight segments.
struct Cartesian {};
/// The unit sphere. Edges are the shorter arcs of great circles.
struct Spherical {};
/// The WGS 84 spheroid. Edges are geodesics.
struct Geographic {};


template <typename T>
using Vector = VectorWithMemoryTracking<T>;

struct Point
{
    Float64 x = 0;
    Float64 y = 0;

    Point() = default;
    Point(Float64 x_, Float64 y_) : x(x_), y(y_) {}

    /// Exact comparison of the coordinates.
    bool operator==(const Point & other) const { return x == other.x && y == other.y; }
};

/// An axis-aligned rectangle.
struct Box
{
    Point min_corner;
    Point max_corner;

    Box() = default;
    Box(const Point & min_corner_, const Point & max_corner_) : min_corner(min_corner_), max_corner(max_corner_) {}
};

using PointsView = std::span<const Point>;


/// Owning types. They are distinct types, so that they can be alternatives of one `std::variant`.

struct MultiPoint : Vector<Point>
{
    using Vector<Point>::Vector;
};

struct LineString : Vector<Point>
{
    using Vector<Point>::Vector;
};

struct MultiLineString : Vector<LineString>
{
    using Vector<LineString>::Vector;
};

struct Ring : Vector<Point>
{
    using Vector<Point>::Vector;
};

struct Polygon
{
    /// The exterior ring.
    Ring outer;
    /// The interior rings (holes).
    Vector<Ring> inners;
};

struct MultiPolygon : Vector<Polygon>
{
    using Vector<Polygon>::Vector;
};

/// A member of a geometry collection: every geometry but a ring and another collection.
/// The index of an alternative is the discriminator of the member in the element type of the `GeometryCollection` data type.
using GeometryCollectionMember = std::variant<LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon>;

/// A heterogeneous collection of geometries, in the order of the input.
/// Collections do not nest: the readers put the members of a nested collection in its place.
struct GeometryCollection : Vector<GeometryCollectionMember>
{
    using Vector<GeometryCollectionMember>::Vector;
};

/// How deep geometry collections can be nested in the input (WKB, WKT, GeoJSON), the outermost collection included.
/// The input can be untrusted, and the nesting is bounded by nothing else.
inline constexpr size_t MAX_GEOMETRY_COLLECTION_NESTING_DEPTH = 128;

/// Polygons in three arrays, the same way as the columns of the `MultiPolygon` data type store them:
/// the points of all rings, the cumulative numbers of points at the end of every ring,
/// and the cumulative numbers of rings at the end of every polygon. The first ring of a polygon is its exterior ring.
/// Algorithms that produce polygons write them in this form: it takes no allocation per ring.
struct FlatMultiPolygon
{
    Vector<Point> points;
    Vector<UInt64> ring_ends;
    Vector<UInt64> polygon_ends;

    void clear()
    {
        points.clear();
        ring_ends.clear();
        polygon_ends.clear();
    }

    [[nodiscard]] bool empty() const { return polygon_ends.empty(); }
    [[nodiscard]] size_t polygonCount() const { return polygon_ends.size(); }
    [[nodiscard]] size_t ringBegin(size_t polygon) const { return polygon == 0 ? 0 : polygon_ends[polygon - 1]; }
    [[nodiscard]] size_t ringEnd(size_t polygon) const { return polygon_ends[polygon]; }
    [[nodiscard]] PointsView ring(size_t ring_index) const
    {
        size_t begin = ring_index == 0 ? 0 : ring_ends[ring_index - 1];
        return PointsView(points.data() + begin, ring_ends[ring_index] - begin);
    }
};

/// Lines in two arrays, like `FlatMultiPolygon`.
struct FlatMultiLineString
{
    Vector<Point> points;
    Vector<UInt64> line_ends;

    void clear()
    {
        points.clear();
        line_ends.clear();
    }

    [[nodiscard]] bool empty() const { return line_ends.empty(); }
    [[nodiscard]] size_t lineCount() const { return line_ends.size(); }
    [[nodiscard]] PointsView line(size_t line_index) const
    {
        size_t begin = line_index == 0 ? 0 : line_ends[line_index - 1];
        return PointsView(points.data() + begin, line_ends[line_index] - begin);
    }
};

MultiPolygon toMultiPolygon(const FlatMultiPolygon & flat);
MultiLineString toMultiLineString(const FlatMultiLineString & flat);


/// Calls `f` for every point of a geometry of an owning type, in the order of the points.

template <typename F>
void forEachPoint(Point & point, F && f)
{
    f(point);
}

template <typename F>
void forEachPoint(const Point & point, F && f)
{
    f(point);
}

template <typename Geometry, typename F>
requires std::is_same_v<std::remove_const_t<Geometry>, MultiPoint> || std::is_same_v<std::remove_const_t<Geometry>, LineString>
    || std::is_same_v<std::remove_const_t<Geometry>, Ring>
void forEachPoint(Geometry & points, F && f)
{
    for (auto & point : points)
        f(point);
}

template <typename Geometry, typename F>
requires std::is_same_v<std::remove_const_t<Geometry>, MultiLineString>
void forEachPoint(Geometry & lines, F && f)
{
    for (auto & line : lines)
        for (auto & point : line)
            f(point);
}

template <typename Geometry, typename F>
requires std::is_same_v<std::remove_const_t<Geometry>, Polygon>
void forEachPoint(Geometry & polygon, F && f)
{
    for (auto & point : polygon.outer)
        f(point);
    for (auto & ring : polygon.inners)
        for (auto & point : ring)
            f(point);
}

template <typename Geometry, typename F>
requires std::is_same_v<std::remove_const_t<Geometry>, MultiPolygon>
void forEachPoint(Geometry & multi_polygon, F && f)
{
    for (auto & polygon : multi_polygon)
        forEachPoint(polygon, f);
}

/// The number of points of a geometry of an owning type.
template <typename Geometry>
size_t pointCount(const Geometry & geometry)
{
    size_t count = 0;
    forEachPoint(geometry, [&](const Point &) { ++count; });
    return count;
}

/// The point is in the box or on its border.
inline bool coveredBy(const Point & point, const Box & box)
{
    return point.x >= box.min_corner.x && point.x <= box.max_corner.x && point.y >= box.min_corner.y && point.y <= box.max_corner.y;
}


/// The type of a geometry. Geometries of different types can have the same structure (a multi-polygon with one polygon
/// without holes and a ring are both one ring), but some algorithms treat them differently, as Boost.Geometry does:
/// for example, the union takes its arguments in the order of their types, which determines the order of the result.
enum class GeometryType : UInt8
{
    Point,
    MultiPoint,
    LineString,
    MultiLineString,
    Ring,
    Polygon,
    MultiPolygon,
    Box,
};

/// The direction of the exterior rings of polygons; the interior rings go the other way.
/// The algorithms work with clockwise exterior rings; `correct` and `isValid` can also bring rings to
/// and check them against the opposite convention.
enum class RingOrder : UInt8
{
    Clockwise,
    Counterclockwise,
};

enum class Dimension : UInt8
{
    /// Every part is a set of points.
    Pointlike,
    /// Every part is a line.
    Linear,
    /// Every part is a ring; `starts_polygon` marks the exterior rings, the other rings are the holes of the last exterior ring.
    Areal,
};

struct Part
{
    const Point * data = nullptr;
    size_t size = 0;
    /// For a ring: it is the exterior ring of a polygon.
    bool starts_polygon = false;

    [[nodiscard]] PointsView points() const { return PointsView(data, size); }
};

/// A geometry as a list of parts that refers to points stored elsewhere. It is cheap to copy.
struct GeometryView
{
    Dimension dimension = Dimension::Areal;
    std::span<const Part> parts;
    GeometryType type = GeometryType::MultiPolygon;
};

/// The number of points of a geometry that is given as a view.
inline size_t pointCount(const GeometryView & geometry)
{
    size_t count = 0;
    for (const Part & part : geometry.parts)
        count += part.size;
    return count;
}

/// Makes `GeometryView` of an owning type. It holds the list of parts, so it must outlive the view;
/// the geometry it was made from must not be changed or destroyed in the meantime.
class GeometryParts
{
public:
    explicit GeometryParts(const Point & point);
    explicit GeometryParts(const MultiPoint & multi_point);
    explicit GeometryParts(const LineString & line_string);
    explicit GeometryParts(const MultiLineString & multi_line_string);
    explicit GeometryParts(const Ring & ring);
    explicit GeometryParts(const Polygon & polygon);
    explicit GeometryParts(const MultiPolygon & multi_polygon);
    explicit GeometryParts(const FlatMultiPolygon & multi_polygon);
    /// The box as a ring: (min, min), (min, max), (max, max), (max, min), (min, min).
    explicit GeometryParts(const Box & box);

    GeometryParts(const GeometryParts &) = delete;
    GeometryParts & operator=(const GeometryParts &) = delete;

    [[nodiscard]] GeometryView view() const { return GeometryView{dimension, std::span<const Part>(parts.data(), parts.size()), type}; }
    operator GeometryView() const { return view(); } /// NOLINT(google-explicit-constructor)

private:
    Dimension dimension;
    GeometryType type;
    Vector<Part> parts;
    Point box_points[5];
};

}
