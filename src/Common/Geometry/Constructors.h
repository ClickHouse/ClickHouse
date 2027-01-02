#pragma once

#include <Common/Geometry/Geometry.h>

#include <span>

/** Constructors of geometries: the functions of PostGIS that make a geometry of other geometries or of numbers
  * (`ST_MakeLine`, `ST_MakePolygon`, `ST_MakeEnvelope`, `ST_Collect`, `ST_TileEnvelope`, `ST_Hexagon`, `ST_SquareGrid`
  * and so on).
  *
  * Every function returns what PostGIS 3.7 returns: NULL of PostGIS is `false`, an error of PostGIS is an exception
  * with the code `BAD_ARGUMENTS`. The arguments are taken as they are stored: coordinates are not checked,
  * and `Ring` is a polygon without holes.
  *
  * A function of a list of geometries takes them as `std::span<const GeometryView>`. NULL elements of an array are
  * skipped by PostGIS: the caller does not put them into the list.
  */

namespace DB::Geo
{

/// `ST_MakeLine(geom1, geom2)`: the points of the two geometries as one `LineString`. Each of them is a `Point` or
/// a `LineString` (an exception is thrown otherwise). An empty geometry adds nothing. If the first point of a
/// `LineString` is equal to the last point that the line already has, it is skipped; a `Point` is always added.
/// The result can have one point (`LINESTRING(1 2)`) or none.
void makeLine(const GeometryView & first, const GeometryView & second, Geometry & result);

/// `ST_MakeLine(geom[])`: the same for a list. It takes more types than the form with two arguments:
/// the points of a `MultiPoint` are added as points are, the lines of a `MultiLineString` as lines are,
/// and polygons are skipped. NULL (false) for a list without points and lines (an empty list, or polygons only).
bool makeLineOfList(std::span<const GeometryView> geometries, Geometry & result);

/// `ST_LineFromMultiPoint`: the points of a `MultiPoint` as a `LineString`. Throws an exception for the other types.
void lineFromMultiPoint(const GeometryView & geometry, Geometry & result);

/// `ST_MakePolygon(shell)`: the polygon whose exterior ring is the `LineString`. Throws an exception if `shell`
/// is not a `LineString`, has less than 4 points or is not closed.
void makePolygon(const GeometryView & shell, Geometry & result);

/// `ST_MakePolygon(shell, holes[])`: the same with holes, to which the same requirements apply.
void makePolygonWithHoles(const GeometryView & shell, std::span<const GeometryView> holes, Geometry & result);

/// `ST_Polygon(line, srid)`: `makePolygon`; there are no spatial reference identifiers, so `srid` is ignored.
void polygonFromLine(const GeometryView & line, Int64 srid, Geometry & result);

/// `ST_MakeEnvelope(xmin, ymin, xmax, ymax)`: the polygon `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`.
/// The arguments are used as they are: they are not put in order, and the polygon is made even if it has no area.
void makeEnvelope(Float64 xmin, Float64 ymin, Float64 xmax, Float64 ymax, Geometry & result);

/// `ST_MakeBox2D(low_left, up_right)` and `Box2D(geometry)` return the type `box2d` in PostGIS. There is no such type
/// here: the functions return the geometry that the cast of the box to `geometry` gives (see `boxToGeometry`
/// in `Accessors.h`): a `Point`, a `LineString` of two points, or a clockwise `Polygon`, depending on whether the box
/// has a width and a height. It is also what `ST_Envelope` of the box gives.

/// The box of two points; its corners are put in order. Throws an exception if an argument is not a `Point` or is empty.
void makeBox2D(const GeometryView & first, const GeometryView & second, Geometry & result);

/// The bounding box of a geometry; NULL for a geometry without points.
bool box2D(const GeometryView & geometry, Geometry & result);

/// `ST_Collect(geom1, geom2)`: a `MultiPoint` of two points, a `MultiLineString` of two lines or a `MultiPolygon` of
/// two polygons. An empty line or polygon becomes an empty element. An empty point is not kept: a `MultiPoint` is
/// a list of points and cannot hold an empty member (PostGIS keeps it as an `EMPTY` member), so two empty points
/// give an empty `MultiPoint`. For every other pair of types (different types, or a multi-geometry) PostGIS returns
/// a `GEOMETRYCOLLECTION`: an exception is thrown here, and `collectOfCollections` of `Collections.h` returns it.
void collect(const GeometryView & first, const GeometryView & second, Geometry & result);

/// `ST_Collect(geom[])`: the same for a list of points, of lines or of polygons. NULL (false) for an empty list.
/// A list of one multi-geometry is a `GEOMETRYCOLLECTION` in PostGIS too: an exception.
bool collectList(std::span<const GeometryView> geometries, Geometry & result);

/// `ST_TileEnvelope(zoom, x, y)`: the rectangle of a tile of the XYZ scheme in Web Mercator (EPSG:3857), as the polygon
/// `(xmin ymin, xmin ymax, xmax ymax, xmax ymin, xmin ymin)`. `zoom` is from 0 to 31; `x` and `y` are from 0 to
/// `2^zoom - 1`; an exception is thrown otherwise.
void tileEnvelope(Int64 zoom, Int64 x, Int64 y, Geometry & result);

/// `ST_TileEnvelope(zoom, x, y, bounds)`: the same for the tiling of the bounding box of `bounds` instead of the square
/// of Web Mercator. Throws an exception if `bounds` is empty or its box has no width or no height.
void tileEnvelopeInBounds(Int64 zoom, Int64 x, Int64 y, const GeometryView & bounds, Geometry & result);

/// `ST_TileEnvelope(zoom, x, y, bounds, margin)`: the tile enlarged by the fraction `margin` of its size
/// on every side and cut by the bounds. `margin` is not less than -0.5 (an exception is thrown otherwise).
void tileEnvelopeInBoundsWithMargin(Int64 zoom, Int64 x, Int64 y, const GeometryView & bounds, Float64 margin, Geometry & result);

/// `ST_TileEnvelope(zoom, x, y, margin => margin)`: the tile of Web Mercator with a margin.
void tileEnvelopeWithMargin(Int64 zoom, Int64 x, Int64 y, Float64 margin, Geometry & result);

/// `ST_Hexagon(size, cell_i, cell_j)`: the hexagon of the hexagonal grid with the edge `size` (two of its edges are
/// horizontal), as a polygon of 7 points that starts from the leftmost vertex and goes counterclockwise,
/// as PostGIS writes it. The centre of the cell `(i, j)` is `(1.5 * size * i, sqrt(3) * size * (j + (i mod 2) / 2))`.
void hexagon(Float64 size, Int64 cell_i, Int64 cell_j, Geometry & result);

/// `ST_Hexagon(size, cell_i, cell_j, origin)`: the grid is shifted by the coordinates of the point `origin`.
/// Throws an exception if `origin` is not a `Point` or is empty.
void hexagonWithOrigin(Float64 size, Int64 cell_i, Int64 cell_j, const GeometryView & origin, Geometry & result);

/// `ST_Square(size, cell_i, cell_j)`: the square `(x0 y0, x0 y1, x1 y1, x1 y0, x0 y0)` of the grid with the side `size`:
/// `x0 = size * i`, `x1 = size * (i + 1)`, and the same for `y` and `j`.
void square(Float64 size, Int64 cell_i, Int64 cell_j, Geometry & result);

/// `ST_Square(size, cell_i, cell_j, origin)`.
void squareWithOrigin(Float64 size, Int64 cell_i, Int64 cell_j, const GeometryView & origin, Geometry & result);

/// The cells of a grid, as `ST_HexagonGrid` and `ST_SquareGrid` return them (they are set-returning in PostGIS):
/// the cell `k` has the indexes `i[k]`, `j[k]` and the points `points[k * points_per_cell]` ...
/// `points[(k + 1) * points_per_cell - 1]`, which are the ring of the polygon that `hexagon` or `square` gives for
/// these indexes (7 or 5 points).
struct GridCells
{
    Vector<Point> points;
    size_t points_per_cell = 0;
    Vector<Int64> i;
    Vector<Int64> j;

    void clear(size_t points_per_cell_)
    {
        points.clear();
        i.clear();
        j.clear();
        points_per_cell = points_per_cell_;
    }

    [[nodiscard]] size_t size() const { return i.size(); }
    [[nodiscard]] PointsView cell(size_t index) const
    {
        return PointsView(points.data() + index * points_per_cell, points_per_cell);
    }
};

/// `ST_HexagonGrid(size, bounds)`: the cells of the hexagonal grid (with the origin in `(0, 0)`) that touch the bounding
/// box of `bounds`, ordered by `i` and then by `j`. There are no cells if `bounds` is empty or `size` is not positive.
/// Throws the exception `TOO_LARGE_ARRAY_SIZE` if there are more than `max_cells` cells, and `BAD_ARGUMENTS`
/// if the size or the box is not finite.
void hexagonGrid(Float64 size, const GeometryView & bounds, GridCells & result, UInt64 max_cells);

/// `ST_SquareGrid(size, bounds)`: the same for the square grid.
void squareGrid(Float64 size, const GeometryView & bounds, GridCells & result, UInt64 max_cells);

/// The cells of `hexagonGrid` and of `squareGrid` as an array of polygons, in the same order and without the indexes
/// of the cells: for the SQL functions.
void hexagonGridPolygons(Float64 size, const GeometryView & bounds, UInt64 max_cells, Vector<Geometry> & result);
void squareGridPolygons(Float64 size, const GeometryView & bounds, UInt64 max_cells, Vector<Geometry> & result);

}
