#pragma once

#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Types.h>

/** A geometry of any type that owns its points.
  *
  * The algorithms whose result can be of different types depending on the data (the intersection of two polygons
  * is a polygon, a line, a point or nothing) write it to a `Geometry`. The types of `Types.h` (`Ring`, `Polygon`,
  * `FlatMultiPolygon` and so on) are for the results that always have one type.
  *
  * The points are in one array, and two arrays of cumulative sizes split it the same way the columns of the
  * geometry data types do, so that a result is moved to a column without conversion and a `Geometry` that is
  * filled row after row allocates nothing.
  *
  *  type             | `points`                      | `part_ends`                      | `polygon_ends`
  * ------------------|-------------------------------|----------------------------------|--------------------------------
  *  Point            | one point, or none (empty)    | not used                         | not used
  *  MultiPoint       | the points                    | not used                         | not used
  *  LineString, Ring | the points                    | not used                         | not used
  *  MultiLineString  | the points of all lines       | the end of every line            | not used
  *  Polygon          | the points of all rings       | the end of every ring            | not used
  *  MultiPolygon     | the points of all rings       | the end of every ring            | the last ring of every polygon
  *
  * The first ring of a polygon is its exterior ring. A geometry without points is empty (`POINT EMPTY`,
  * `POLYGON EMPTY` and so on).
  */

namespace DB::Geo
{

struct Geometry
{
    GeometryType type = GeometryType::Point;
    Vector<Point> points;
    /// The cumulative numbers of points at the ends of the lines or the rings.
    Vector<UInt64> part_ends;
    /// The cumulative numbers of rings at the ends of the polygons of a multi-polygon.
    Vector<UInt64> polygon_ends;

    Geometry() = default;
    explicit Geometry(GeometryType type_) : type(type_) {}

    /// Starts an empty geometry of the type. The memory is kept.
    void clear(GeometryType type_)
    {
        type = type_;
        points.clear();
        part_ends.clear();
        polygon_ends.clear();
    }

    void clear() { clear(type); }

    /// Building. A line or a ring of a `MultiLineString`, a `Polygon` or a `MultiPolygon` is finished by `endPart`,
    /// and a polygon of a `MultiPolygon` by `endPolygon`, after its last ring.

    void add(const Point & point)
    {
        if (points.size() == points.capacity()) [[unlikely]]
            addToFull(point);
        else
            points.push_back(point);
    }

    void add(Float64 x, Float64 y) { add(Point(x, y)); }

    void add(PointsView sequence)
    {
        if (sequence.size() < long_sequence && points.capacity() - points.size() >= sequence.size()) [[likely]]
            points.insert(points.end(), sequence.begin(), sequence.end());
        else
            addLong(sequence);
    }

    void endPart() { part_ends.push_back(points.size()); }
    void endPolygon() { polygon_ends.push_back(part_ends.size()); }

    void addPart(PointsView sequence)
    {
        add(sequence);
        endPart();
    }

    /// Reading.

    [[nodiscard]] bool empty() const { return points.empty(); }

    [[nodiscard]] bool hasParts() const
    {
        return type == GeometryType::MultiLineString || type == GeometryType::Polygon || type == GeometryType::MultiPolygon;
    }

    /// The number of sequences of points: the lines, the rings, or one sequence of all points for the other types
    /// (none if the geometry is empty).
    [[nodiscard]] size_t partCount() const
    {
        if (hasParts())
            return part_ends.size();
        return points.empty() ? 0 : 1;
    }

    [[nodiscard]] size_t partBegin(size_t part) const { return hasParts() && part != 0 ? part_ends[part - 1] : 0; }
    [[nodiscard]] size_t partEnd(size_t part) const { return hasParts() ? part_ends[part] : points.size(); }

    [[nodiscard]] PointsView part(size_t index) const
    {
        const size_t begin = partBegin(index);
        return PointsView(points.data() + begin, partEnd(index) - begin);
    }

    /// The number of polygons of an areal geometry; 0 for the other types.
    [[nodiscard]] size_t polygonCount() const
    {
        switch (type)
        {
            case GeometryType::MultiPolygon: return polygon_ends.size();
            case GeometryType::Polygon: return part_ends.empty() ? 0 : 1;
            case GeometryType::Ring: return points.empty() ? 0 : 1;
            default: return 0;
        }
    }

    /// The rings of a polygon of an areal geometry are the parts `[polygonBegin, polygonEnd)`.
    [[nodiscard]] size_t polygonBegin(size_t polygon) const
    {
        return type == GeometryType::MultiPolygon && polygon != 0 ? polygon_ends[polygon - 1] : 0;
    }

    [[nodiscard]] size_t polygonEnd(size_t polygon) const
    {
        return type == GeometryType::MultiPolygon ? polygon_ends[polygon] : partCount();
    }

    [[nodiscard]] Dimension dimension() const;

    /// Copies a geometry.
    void assign(const GeometryView & view);

    /// A sequence of that many points and more is counted in the steps of the call, and it is added in blocks,
    /// with a look at the query between them. A geometry can be built from thousands of sequences of thousands of points.
    /// A sequence that the memory of the points has no place for is added the same way: the points of a result
    /// can be gigabytes, and they are copied to their new memory in blocks.
    static constexpr size_t long_sequence = 64;
    void addLong(PointsView sequence);

    /// Adds a point when the memory of the points is full. The point can be one of the geometry itself.
    void addToFull(Point point);

    /// Takes the content of the polygons or of the lines; `flat` is left empty.
    void assign(FlatMultiPolygon && flat);
    void assign(FlatMultiLineString && flat);

    /// Replaces a multi-geometry of one element by the element (a `MultiPolygon` of one polygon becomes a `Polygon`,
    /// and so on), as the functions that return "the simplest type" do.
    void unwrapSingle();

    /// The opposite: a `Point` becomes a `MultiPoint`, a `LineString` a `MultiLineString`, a `Ring` or a `Polygon`
    /// a `MultiPolygon`.
    void wrapInMulti();

    /// A `Ring` becomes a `Polygon` of one ring.
    void ringToPolygon();

    /// The view of the geometry. `parts` is the memory for the list of its parts: it must outlive the view,
    /// and the geometry must not be changed in the meantime.
    [[nodiscard]] GeometryView view(Vector<Part> & parts) const;
};

/// The dimension of the geometries of a type.
Dimension dimensionOf(GeometryType type);

/// The number of polygons of an areal geometry that is given as a view.
size_t polygonCount(const GeometryView & geometry);

/// The geometry has no points.
inline bool isEmpty(const GeometryView & geometry)
{
    for (const Part & part : geometry.parts)
        if (part.size != 0)
            return false;
    return true;
}

/// Calls `f(PointsView points, bool is_closed)` for every line of a geometry, where the rings of areal geometries
/// are lines too (their boundaries). Point-like geometries have no lines.
template <typename F>
void forEachLine(const GeometryView & geometry, F && f)
{
    if (geometry.dimension == Dimension::Pointlike)
        return;
    const bool is_areal = geometry.dimension == Dimension::Areal;
    for (const Part & part : geometry.parts)
        if (part.size != 0)
            f(part.points(), is_areal);
}

/// Calls `f(const Point &)` for every point of a geometry.
template <typename F>
void forEachPoint(const GeometryView & geometry, F && f)
{
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        forEachIndexWithInterrupt(0, part.size, [&](size_t i) { f(part.data[i]); });
    }
}

/// Calls `f(const Point & a, const Point & b)` for every segment of the lines and of the rings of a geometry.
/// A ring that is not closed gets its closing segment.
template <typename F>
void forEachSegment(const GeometryView & geometry, F && f)
{
    if (geometry.dimension == Dimension::Pointlike)
        return;
    const bool is_areal = geometry.dimension == Dimension::Areal;
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        forEachIndexWithInterrupt(1, part.size, [&](size_t i) { f(part.data[i - 1], part.data[i]); });
        if (is_areal && part.size > 1 && !(part.data[0] == part.data[part.size - 1]))
            f(part.data[part.size - 1], part.data[0]);
    }
}

}
