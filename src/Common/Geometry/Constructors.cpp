#include <Common/Geometry/Constructors.h>

#include <Common/Exception.h>
#include <Common/Geometry/Accessors.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/WideExponent.h>

#include <algorithm>
#include <cmath>
#include <initializer_list>
#include <limits>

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

/// Adds the points of a geometry to a line that is being made of several geometries.
void appendToLine(Geometry & line, const GeometryView & geometry)
{
    switch (geometry.type)
    {
        case GeometryType::Point:
        case GeometryType::MultiPoint:
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                line.add(part.points());
            }
            break;
        case GeometryType::LineString:
        case GeometryType::MultiLineString:
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                if (part.size == 0)
                    continue;
                /// A line that continues from the last point does not repeat it.
                const bool skip_first = !line.points.empty() && line.points.back() == part.data[0];
                line.add(part.points().subspan(skip_first ? 1 : 0));
            }
            break;
        default:
            break;
    }
}

/// The points of an argument that must be a closed line of at least 4 points: a ring of a polygon.
PointsView ringOfLine(const GeometryView & line, std::string_view what)
{
    if (line.type != GeometryType::LineString)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} must be a LineString, got {}", what, geometryTypeName(line.type));
    const PointsView points = line.parts.empty() ? PointsView() : line.parts[0].points();
    if (points.size() < 4)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} must have at least 4 points, got {}", what, points.size());
    if (!(points.front() == points.back()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} must be closed: its last point must be equal to the first one", what);
    return points;
}

Point pointArgument(const GeometryView & geometry, std::string_view what)
{
    if (geometry.type != GeometryType::Point)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} must be a Point, got {}", what, geometryTypeName(geometry.type));
    Point point;
    if (!startPoint(geometry, point))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The {} must not be an empty point", what);
    return point;
}

void addRectangle(Geometry & result, Float64 xmin, Float64 ymin, Float64 xmax, Float64 ymax)
{
    result.add(xmin, ymin);
    result.add(xmin, ymax);
    result.add(xmax, ymax);
    result.add(xmax, ymin);
    result.add(xmin, ymin);
}

/// What `collect` makes of a geometry of the type.
GeometryType collectedType(GeometryType type)
{
    switch (type)
    {
        case GeometryType::Point:
            return GeometryType::MultiPoint;
        case GeometryType::LineString:
            return GeometryType::MultiLineString;
        case GeometryType::Ring:
        case GeometryType::Box:
        case GeometryType::Polygon:
            return GeometryType::MultiPolygon;
        default:
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot collect a {} with other geometries: the result would be a geometry collection, which is not supported",
                geometryTypeName(type));
    }
}

void collectElement(Geometry & result, const GeometryView & geometry)
{
    if (collectedType(geometry.type) != result.type)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot collect geometries of different types ({} into a {}): the result would be a geometry collection, "
            "which is not supported",
            geometryTypeName(geometry.type), geometryTypeName(result.type));

    switch (result.type)
    {
        case GeometryType::MultiPoint:
            /// A `MultiPoint` is a list of points and cannot hold an empty member, so an empty point is not kept
            /// (PostGIS keeps it as an `EMPTY` member). It is the way a text with `MULTIPOINT(EMPTY,(1 1))` is read.
            /// A point with NaN coordinates is an empty point only as a `Point`: it must not get into a `MultiPoint`.
            if (!isEmpty(geometry))
                result.add(geometry.parts[0].data[0]);
            break;
        case GeometryType::MultiLineString:
            for (const Part & part : geometry.parts)
            {
                checkInterrupt();
                result.add(part.points());
            }
            result.endPart();
            break;
        default:
            if (!isEmpty(geometry))
            {
                for (const Part & part : geometry.parts)
                {
                    checkInterrupt();
                    result.addPart(part.points());
                }
            }
            result.endPolygon();
            break;
    }
}

/// The half of the side of the square of Web Mercator: the half of the equator of the sphere of the radius 6378137.
constexpr Float64 web_mercator_max = 20037508.342789244;

/// The side of a tile that is `steps` tiles away from the side `from` of the bounds, towards their side `to`:
/// `from + (to - from) / tile_count * steps` with a wide exponent, if it is not a number in `Float64` (`plain`).
NO_INLINE Float64 tileSideOfAnyMagnitude(Float64 plain, Float64 from, Float64 to, Float64 tile_count, Float64 steps)
{
    if (std::isfinite(plain))
        return plain;
    return (WideExponent(from) + (WideExponent(to) - WideExponent(from)) / WideExponent(tile_count) * WideExponent(steps)).value();
}

void tileEnvelopeOfBox(Int64 zoom, Int64 x, Int64 y, const Box & box, Float64 margin, Geometry & result)
{
    if (zoom < 0 || zoom > 31)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The zoom of a tile must be from 0 to 31, got {}", zoom);
    const Int64 tiles = Int64(1) << zoom;
    if (x < 0 || x >= tiles)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The x of a tile at the zoom {} must be from 0 to {}, got {}", zoom, tiles - 1, x);
    if (y < 0 || y >= tiles)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The y of a tile at the zoom {} must be from 0 to {}, got {}", zoom, tiles - 1, y);
    if (margin < -0.5)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The margin of a tile must not be less than -0.5 (-50%), got {}", margin);

    const Float64 width = box.max_corner.x - box.min_corner.x;
    const Float64 height = box.max_corner.y - box.min_corner.y;
    if (width <= 0 || height <= 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The bounds of the tiles must have a width and a height");

    const Float64 tile_count = static_cast<Float64>(tiles);
    const Float64 tile_width = width / tile_count;
    const Float64 tile_height = height / tile_count;
    const Float64 column = static_cast<Float64>(x);
    const Float64 row = static_cast<Float64>(y);

    Float64 xmin = box.min_corner.x + tile_width * (column - margin);
    Float64 xmax = box.min_corner.x + tile_width * (column + 1 + margin);
    /// The rows are counted from the top.
    Float64 ymin = box.max_corner.y - tile_height * (row + 1 + margin);
    Float64 ymax = box.max_corner.y - tile_height * (row - margin);

    /// The width of bounds between the two ends of the range of `Float64` (from -1e308 to 1e308) is not a number
    /// of it, but the sides of all their tiles are. With a width that is a number a side is not finite only if
    /// the margin is not, or if the side is far outside of the bounds, and it is cut by them below.
    if (!std::isfinite(width) || !std::isfinite(height)) [[unlikely]]
    {
        xmin = tileSideOfAnyMagnitude(xmin, box.min_corner.x, box.max_corner.x, tile_count, column - margin);
        xmax = tileSideOfAnyMagnitude(xmax, box.min_corner.x, box.max_corner.x, tile_count, column + 1 + margin);
        ymin = tileSideOfAnyMagnitude(ymin, box.max_corner.y, box.min_corner.y, tile_count, row + 1 + margin);
        ymax = tileSideOfAnyMagnitude(ymax, box.max_corner.y, box.min_corner.y, tile_count, row - margin);
    }

    /// A tile with its margins that is wider than the bounds takes their whole width.
    if (1 + margin * 2 > static_cast<Float64>(tiles))
    {
        xmin = box.min_corner.x;
        xmax = box.max_corner.x;
    }

    /// The tile is cut by the bounds. The order of the arguments matters: `std::max` and `std::min` return the first
    /// one if the comparison is false, so NaN (of a NaN margin) is kept.
    xmin = std::max(xmin, box.min_corner.x);
    xmax = std::min(xmax, box.max_corner.x);
    ymin = std::max(ymin, box.min_corner.y);
    ymax = std::min(ymax, box.max_corner.y);

    result.clear(GeometryType::Polygon);
    addRectangle(result, xmin, ymin, xmax, ymax);
    result.endPart();
}

Box boundsOfTiles(const GeometryView & bounds)
{
    Box box;
    if (!boundingBox(bounds, box))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The bounds of the tiles must not be an empty geometry");
    return box;
}

/// The ratio of the height of an equilateral triangle to its side, as PostGIS has it: the cosine of 30 degrees
/// rounded up, which is greater than the correctly rounded `sqrt(3) / 2` by one unit in the last place.
constexpr Float64 hexagon_height_ratio = 0.8660254037844387;

/// The vertices of a hexagon relative to its centre, in the units of `size` and of the height of the triangle.
constexpr Float64 hexagon_x[7] = {-1, -0.5, 0.5, 1, 0.5, -0.5, -1};
constexpr Float64 hexagon_y[7] = {0, -1, -1, 0, 1, 1, 0};

/// A coordinate of a cell of a grid: `origin + size * steps`. If the origin is at one end of the range of `Float64`,
/// a cell at the other end is further from it than the largest number, and the product is calculated
/// with a wide exponent then. A coordinate that is beyond the range is infinite.
/// It is for the cells that have a coordinate that is not finite in `Float64`: the sum of the least and
/// of the greatest coordinates of a cell is not finite then, which is one check for a cell.
NO_INLINE Float64 gridCoordinateOfAnyMagnitude(Float64 origin, Float64 size, Float64 steps)
{
    const Float64 plain = origin + size * steps;
    if (std::isfinite(plain))
        return plain;
    return (WideExponent(origin) + WideExponent(size) * WideExponent(steps)).value();
}

/// The place of a coordinate among the cells of a grid, in cells: `(coordinate + offset) / (size * factor)`.
/// At the end of the range of `Float64` the sum or the step is not a number of it.
Float64 gridSteps(Float64 coordinate, Float64 offset, Float64 size, Float64 factor)
{
    const Float64 sum = coordinate + offset;
    const Float64 step = size * factor;
    if (std::isfinite(sum) && std::isfinite(step)) [[likely]]
        return sum / step;
    return ((WideExponent(coordinate) + WideExponent(offset)) / (WideExponent(size) * WideExponent(factor))).value();
}

void addHexagon(Vector<Point> & points, Float64 size, Int64 cell_i, Int64 cell_j, const Point & origin)
{
    const Float64 height = size * hexagon_height_ratio;
    const Float64 column = 1.5 * static_cast<Float64>(cell_i);
    /// The cells of the odd columns are shifted up by a half of a cell.
    const Float64 row = 2 * static_cast<Float64>(cell_j) + (cell_i % 2 != 0 ? 1.0 : 0.0);
    for (size_t k = 0; k < 7; ++k)
        points.emplace_back(origin.x + size * (column + hexagon_x[k]), origin.y + height * (row + hexagon_y[k]));

    /// The left and the right vertices, and one of the lower and one of the upper ones: the others are between them.
    Point * const cell = points.data() + (points.size() - 7);
    if (std::isfinite(cell[0].x + cell[3].x + cell[1].y + cell[4].y)) [[likely]]
        return;

    for (size_t k = 0; k < 7; ++k)
        cell[k] = Point(
            gridCoordinateOfAnyMagnitude(origin.x, size, column + hexagon_x[k]),
            gridCoordinateOfAnyMagnitude(origin.y, height, row + hexagon_y[k]));
}

void addSquare(Vector<Point> & points, Float64 size, Int64 cell_i, Int64 cell_j, const Point & origin)
{
    Float64 xmin = origin.x + size * static_cast<Float64>(cell_i);
    Float64 ymin = origin.y + size * static_cast<Float64>(cell_j);
    Float64 xmax = origin.x + size * (static_cast<Float64>(cell_i) + 1);
    Float64 ymax = origin.y + size * (static_cast<Float64>(cell_j) + 1);
    if (!std::isfinite(xmin + ymin + xmax + ymax)) [[unlikely]]
    {
        xmin = gridCoordinateOfAnyMagnitude(origin.x, size, static_cast<Float64>(cell_i));
        ymin = gridCoordinateOfAnyMagnitude(origin.y, size, static_cast<Float64>(cell_j));
        xmax = gridCoordinateOfAnyMagnitude(origin.x, size, static_cast<Float64>(cell_i) + 1);
        ymax = gridCoordinateOfAnyMagnitude(origin.y, size, static_cast<Float64>(cell_j) + 1);
    }
    points.emplace_back(xmin, ymin);
    points.emplace_back(xmin, ymax);
    points.emplace_back(xmax, ymax);
    points.emplace_back(xmax, ymin);
    points.emplace_back(xmin, ymin);
}

/// The greatest number of single precision that is not greater than the value, and the least one that is not less.
/// A value outside of the range of single precision is left as it is.
Float64 roundDownToFloat32(Float64 value)
{
    if (!(std::fabs(value) <= static_cast<Float64>(std::numeric_limits<Float32>::max())))
        return value;
    Float32 rounded = static_cast<Float32>(value);
    if (static_cast<Float64>(rounded) > value)
        rounded = std::nextafterf(rounded, -std::numeric_limits<Float32>::infinity());
    return static_cast<Float64>(rounded);
}

Float64 roundUpToFloat32(Float64 value)
{
    if (!(std::fabs(value) <= static_cast<Float64>(std::numeric_limits<Float32>::max())))
        return value;
    Float32 rounded = static_cast<Float32>(value);
    if (static_cast<Float64>(rounded) < value)
        rounded = std::nextafterf(rounded, std::numeric_limits<Float32>::infinity());
    return static_cast<Float64>(rounded);
}

/// The bounding box for a grid; false if there are no cells.
///
/// PostGIS chooses the cells by the bounding box that it keeps with a geometry, which is in single precision:
/// the exact box rounded outwards. It matters when a side of the box lies on a side of a cell (the bounds
/// `[0.4, 0.8]` with the cells of the size 0.1 begin from the cell 3, because 0.4 becomes a bit less), so the same
/// box is used here, in order to return the same cells.
bool boundsOfGrid(Float64 size, const GeometryView & bounds, Box & box)
{
    if (!boundingBox(bounds, box) || size <= 0 || std::isnan(size))
        return false;
    if (!std::isfinite(size) || !std::isfinite(box.min_corner.x) || !std::isfinite(box.min_corner.y)
        || !std::isfinite(box.max_corner.x) || !std::isfinite(box.max_corner.y))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The size of the cells and the bounds of a grid must be finite");
    box.min_corner.x = roundDownToFloat32(box.min_corner.x);
    box.min_corner.y = roundDownToFloat32(box.min_corner.y);
    box.max_corner.x = roundUpToFloat32(box.max_corner.x);
    box.max_corner.y = roundUpToFloat32(box.max_corner.y);
    return true;
}

/// The indexes of cells are whole numbers in `Float64` until they are known to be few.
void checkCellCount(Float64 count, std::initializer_list<Float64> indexes, UInt64 max_cells)
{
    if (!(count <= static_cast<Float64>(max_cells)))
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
            "The grid has too many cells in the bounds: {}, the maximum is {}", count, max_cells);
    /// Whole numbers above 2^53 are not all representable. An index can also be infinite or NaN, if the division
    /// of the bounds by the size of the cells overflows; every index is checked, because the count is not NaN then.
    constexpr Float64 max_exact = 9007199254740992.0;
    for (const Float64 index : indexes)
        if (!(std::fabs(index) <= max_exact))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The bounds of the grid are too far from its origin for the size of the cells");
}

}

void makeLine(const GeometryView & first, const GeometryView & second, Geometry & result)
{
    for (const GeometryView * geometry : {&first, &second})
        if (geometry->type != GeometryType::Point && geometry->type != GeometryType::LineString)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The geometries to make a line of must be Point or LineString, got {}", geometryTypeName(geometry->type));

    result.clear(GeometryType::LineString);
    appendToLine(result, first);
    appendToLine(result, second);
}

bool makeLineOfList(std::span<const GeometryView> geometries, Geometry & result)
{
    /// A list without points and lines (an empty list, or polygons only) gives NULL in PostGIS.
    bool has_points_or_lines = false;
    for (const GeometryView & geometry : geometries)
        has_points_or_lines = has_points_or_lines || dimensionOf(geometry.type) != Dimension::Areal;
    checkInterruptAfterPass(geometries.size());
    if (!has_points_or_lines)
        return false;

    result.clear(GeometryType::LineString);
    for (const GeometryView & geometry : geometries)
    {
        /// A geometry of the list is a step, also a point, which is a geometry without a loop of its own.
        checkInterrupt();
        appendToLine(result, geometry);
    }
    return true;
}

void lineFromMultiPoint(const GeometryView & geometry, Geometry & result)
{
    if (geometry.type != GeometryType::MultiPoint)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument must be a MultiPoint, got {}", geometryTypeName(geometry.type));
    result.clear(GeometryType::LineString);
    for (const Part & part : geometry.parts)
    {
        checkInterrupt();
        result.add(part.points());
    }
}

void makePolygon(const GeometryView & shell, Geometry & result)
{
    makePolygonWithHoles(shell, {}, result);
}

void makePolygonWithHoles(const GeometryView & shell, std::span<const GeometryView> holes, Geometry & result)
{
    /// All arguments are checked before the result is written.
    const PointsView exterior = ringOfLine(shell, "shell of the polygon");
    for (const GeometryView & hole : holes)
    {
        checkInterrupt();
        ringOfLine(hole, "hole of the polygon");
    }

    result.clear(GeometryType::Polygon);
    result.addPart(exterior);
    for (const GeometryView & hole : holes)
    {
        checkInterrupt();
        result.addPart(hole.parts[0].points());
    }
}

void polygonFromLine(const GeometryView & line, Int64, Geometry & result)
{
    makePolygon(line, result);
}

void makeEnvelope(Float64 xmin, Float64 ymin, Float64 xmax, Float64 ymax, Geometry & result)
{
    result.clear(GeometryType::Polygon);
    addRectangle(result, xmin, ymin, xmax, ymax);
    result.endPart();
}

void makeBox2D(const GeometryView & first, const GeometryView & second, Geometry & result)
{
    const Point a = pointArgument(first, "first corner of the box");
    const Point b = pointArgument(second, "second corner of the box");
    boxToGeometry(Box(Point(std::min(a.x, b.x), std::min(a.y, b.y)), Point(std::max(a.x, b.x), std::max(a.y, b.y))), result);
}

bool box2D(const GeometryView & geometry, Geometry & result)
{
    Box box;
    if (!boundingBox(geometry, box))
        return false;
    boxToGeometry(box, result);
    return true;
}

void collect(const GeometryView & first, const GeometryView & second, Geometry & result)
{
    result.clear(collectedType(first.type));
    collectElement(result, first);
    collectElement(result, second);
}

bool collectList(std::span<const GeometryView> geometries, Geometry & result)
{
    if (geometries.empty())
        return false;
    result.clear(collectedType(geometries[0].type));
    for (const GeometryView & geometry : geometries)
    {
        checkInterrupt();
        collectElement(result, geometry);
    }
    return true;
}

void tileEnvelope(Int64 zoom, Int64 x, Int64 y, Geometry & result)
{
    tileEnvelopeWithMargin(zoom, x, y, 0, result);
}

void tileEnvelopeWithMargin(Int64 zoom, Int64 x, Int64 y, Float64 margin, Geometry & result)
{
    const Box box(Point(-web_mercator_max, -web_mercator_max), Point(web_mercator_max, web_mercator_max));
    tileEnvelopeOfBox(zoom, x, y, box, margin, result);
}

void tileEnvelopeInBounds(Int64 zoom, Int64 x, Int64 y, const GeometryView & bounds, Geometry & result)
{
    tileEnvelopeOfBox(zoom, x, y, boundsOfTiles(bounds), 0, result);
}

void tileEnvelopeInBoundsWithMargin(Int64 zoom, Int64 x, Int64 y, const GeometryView & bounds, Float64 margin, Geometry & result)
{
    tileEnvelopeOfBox(zoom, x, y, boundsOfTiles(bounds), margin, result);
}

void hexagon(Float64 size, Int64 cell_i, Int64 cell_j, Geometry & result)
{
    result.clear(GeometryType::Polygon);
    addHexagon(result.points, size, cell_i, cell_j, Point(0, 0));
    result.endPart();
}

void hexagonWithOrigin(Float64 size, Int64 cell_i, Int64 cell_j, const GeometryView & origin, Geometry & result)
{
    const Point shift = pointArgument(origin, "origin of the grid");
    result.clear(GeometryType::Polygon);
    addHexagon(result.points, size, cell_i, cell_j, shift);
    result.endPart();
}

void square(Float64 size, Int64 cell_i, Int64 cell_j, Geometry & result)
{
    result.clear(GeometryType::Polygon);
    addSquare(result.points, size, cell_i, cell_j, Point(0, 0));
    result.endPart();
}

void squareWithOrigin(Float64 size, Int64 cell_i, Int64 cell_j, const GeometryView & origin, Geometry & result)
{
    const Point shift = pointArgument(origin, "origin of the grid");
    result.clear(GeometryType::Polygon);
    addSquare(result.points, size, cell_i, cell_j, shift);
    result.endPart();
}

void hexagonGrid(Float64 size, const GeometryView & bounds, GridCells & result, UInt64 max_cells)
{
    result.clear(7);
    Box box;
    if (!boundsOfGrid(size, bounds, box))
        return;

    /// The column `i` takes `x` from `1.5 * size * i - size` to `1.5 * size * i + size`:
    /// the columns that have a common point with the box are taken.
    const Float64 column_min = std::ceil(gridSteps(box.min_corner.x, -size, size, 1.5));
    const Float64 column_max = std::floor(gridSteps(box.max_corner.x, size, size, 1.5));

    /// The cell `j` of an even column takes `y` from `(2 * j - 1) * height` to `(2 * j + 1) * height`, and the cells
    /// that have a common point with the box are taken. The cell `j` of an odd column takes `y` from `2 * j * height`
    /// to `(2 * j + 2) * height`, and its upper side does not count: this is how PostGIS chooses the cells.
    const Float64 height = size * hexagon_height_ratio;
    const Float64 even_row_min = std::ceil(gridSteps(box.min_corner.y, -height, height, 2));
    const Float64 even_row_max = std::floor(gridSteps(box.max_corner.y, height, height, 2));
    const Float64 odd_row_min = std::floor(gridSteps(box.min_corner.y, 0, height, 2));
    const Float64 odd_row_max = std::floor(gridSteps(box.max_corner.y, 0, height, 2));

    const Float64 columns = std::max(0.0, column_max - column_min + 1);
    const Float64 even_rows = std::max(0.0, even_row_max - even_row_min + 1);
    const Float64 odd_rows = std::max(0.0, odd_row_max - odd_row_min + 1);
    /// An upper estimate for the check, then the exact number.
    checkCellCount(columns * std::max(even_rows, odd_rows),
        {column_min, column_max, even_row_min, even_row_max, odd_row_min, odd_row_max}, max_cells);

    const Int64 first_column = static_cast<Int64>(column_min);
    const Int64 last_column = static_cast<Int64>(column_max);
    for (Int64 i = first_column; i <= last_column; ++i)
    {
        const bool odd = i % 2 != 0;
        const Int64 first_row = static_cast<Int64>(odd ? odd_row_min : even_row_min);
        const Int64 last_row = static_cast<Int64>(odd ? odd_row_max : even_row_max);
        for (Int64 j = first_row; j <= last_row; ++j)
        {
            checkInterrupt();
            addHexagon(result.points, size, i, j, Point(0, 0));
            result.i.push_back(i);
            result.j.push_back(j);
        }
    }
}

void squareGrid(Float64 size, const GeometryView & bounds, GridCells & result, UInt64 max_cells)
{
    result.clear(5);
    Box box;
    if (!boundsOfGrid(size, bounds, box))
        return;

    /// The cell `i` takes `x` from `size * i` to `size * (i + 1)`, and its upper side does not count.
    const Float64 column_min = std::floor(box.min_corner.x / size);
    const Float64 column_max = std::floor(box.max_corner.x / size);
    const Float64 row_min = std::floor(box.min_corner.y / size);
    const Float64 row_max = std::floor(box.max_corner.y / size);

    const Float64 columns = std::max(0.0, column_max - column_min + 1);
    const Float64 rows = std::max(0.0, row_max - row_min + 1);
    checkCellCount(columns * rows, {column_min, column_max, row_min, row_max}, max_cells);

    const Int64 first_column = static_cast<Int64>(column_min);
    const Int64 last_column = static_cast<Int64>(column_max);
    const Int64 first_row = static_cast<Int64>(row_min);
    const Int64 last_row = static_cast<Int64>(row_max);
    for (Int64 i = first_column; i <= last_column; ++i)
    {
        for (Int64 j = first_row; j <= last_row; ++j)
        {
            checkInterrupt();
            addSquare(result.points, size, i, j, Point(0, 0));
            result.i.push_back(i);
            result.j.push_back(j);
        }
    }
}

namespace
{

void cellsToPolygons(const GridCells & cells, Vector<Geometry> & result)
{
    result.clear();
    result.reserve(cells.size());
    for (size_t i = 0; i < cells.size(); ++i)
    {
        checkInterrupt();
        Geometry & polygon = result.emplace_back();
        polygon.clear(GeometryType::Polygon);
        polygon.addPart(cells.cell(i));
    }
}

}

void hexagonGridPolygons(Float64 size, const GeometryView & bounds, UInt64 max_cells, Vector<Geometry> & result)
{
    GridCells cells;
    hexagonGrid(size, bounds, cells, max_cells);
    cellsToPolygons(cells, result);
}

void squareGridPolygons(Float64 size, const GeometryView & bounds, UInt64 max_cells, Vector<Geometry> & result)
{
    GridCells cells;
    squareGrid(size, bounds, cells, max_cells);
    cellsToPolygons(cells, result);
}

}

}
