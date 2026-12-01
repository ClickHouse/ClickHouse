#include <Functions/geometryConverters.h>

#include <Common/Exception.h>
#include <Common/Geometry/Measures.h>
#include <Common/NaNUtils.h>
#include <Common/typeid_cast.h>

#include <cmath>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
}

GeometryKind getGeometryKind(const DataTypePtr & type)
{
    const auto & factory = DataTypeFactory::instance();

    auto has_name = [&](std::string_view name) { return type->getCustomName() && type->getCustomName()->getName() == name; };

    if (factory.get("Point")->equals(*type))
        return GeometryKind::Point;

    /// We should take the name into consideration to avoid ambiguity.
    /// Because for example both MultiPoint and Ring are resolved to Array(Tuple(Point)).
    if (factory.get("MultiPoint")->equals(*type) && has_name("MultiPoint"))
        return GeometryKind::MultiPoint;

    /// Both Ring and LineString are resolved to Array(Tuple(Point)).
    if (factory.get("LineString")->equals(*type) && has_name("LineString"))
        return GeometryKind::LineString;

    /// Both MultiLineString and Polygon are resolved to Array(Array(Point)).
    if (factory.get("MultiLineString")->equals(*type) && has_name("MultiLineString"))
        return GeometryKind::MultiLineString;

    /// For backward compatibility if we call this function not on a custom type, we will consider Array(Tuple(Point)) as type Ring.
    if (factory.get("Ring")->equals(*type))
        return GeometryKind::Ring;

    if (factory.get("Polygon")->equals(*type))
        return GeometryKind::Polygon;

    if (factory.get("MultiPolygon")->equals(*type))
        return GeometryKind::MultiPolygon;

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown geometry type {}", type->getName());
}

void checkGeometryArgumentsAreAreal(GeometryKind left, GeometryKind right, const String & function_name)
{
    for (const auto & [kind, name] : {std::pair{GeometryKind::Point, "Point"}, std::pair{GeometryKind::LineString, "LineString"},
             std::pair{GeometryKind::MultiLineString, "MultiLineString"}, std::pair{GeometryKind::MultiPoint, "MultiPoint"}})
    {
        if (left == kind || right == kind)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Any argument of function {} must not be {}", function_name, name);
    }
}

void checkGeometryArgumentsAreNotPoints(GeometryKind left, GeometryKind right, const String & function_name)
{
    if (left == GeometryKind::Point || right == GeometryKind::Point)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Any argument of function {} must not be Point", function_name);
}

namespace
{

/// The coordinates of a column of points.
struct PointsOfColumn
{
    const Float64 * x;
    const Float64 * y;
    size_t size;

    explicit PointsOfColumn(const IColumn & column)
    {
        const auto & tuple = typeid_cast<const ColumnTuple &>(column);
        const auto & tuple_columns = tuple.getColumns();
        x = typeid_cast<const ColumnFloat64 &>(*tuple_columns[0]).getData().data();
        y = typeid_cast<const ColumnFloat64 &>(*tuple_columns[1]).getData().data();
        size = column.size();
    }
};

[[noreturn]] void throwBadCoordinate(Float64 first, Float64 second)
{
    if (isNaN(first) || isNaN(second))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Point's component must not be NaN");
    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Point's component must not be infinite");
}

/// Copies the points `[begin, end)` of a column to `out`, where there must be room for them.
/// With `check_finite`, throws if a coordinate is NaN or infinite.
void copyPoints(const PointsOfColumn & column, size_t begin, size_t end, Geo::Point * out, bool check_finite = true)
{
    /// One pass to copy, with the check of all values combined into a single flag: the loop has no branches.
    bool all_finite = true;
    for (size_t i = begin; i < end; ++i)
    {
        const Float64 first = column.x[i];
        const Float64 second = column.y[i];
        if (!std::isfinite(first) || !std::isfinite(second))
            all_finite = false;
        out[i - begin] = Geo::Point(first, second);
    }

    if (!all_finite && check_finite)
    {
        for (size_t i = begin; i < end; ++i)
            if (!std::isfinite(column.x[i]) || !std::isfinite(column.y[i]))
                throwBadCoordinate(column.x[i], column.y[i]);
    }
}

template <typename Sequence>
VectorWithMemoryTracking<Sequence> convertSequences(const ColumnPtr & col)
{
    const auto & array = typeid_cast<const ColumnArray &>(*col);
    const IColumn::Offsets & offsets = array.getOffsets();
    PointsOfColumn points(array.getData());

    VectorWithMemoryTracking<Sequence> answer(offsets.size());
    size_t prev_offset = 0;
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        answer[i].resize(offsets[i] - prev_offset);
        copyPoints(points, prev_offset, offsets[i], answer[i].data());
        prev_offset = offsets[i];
    }
    return answer;
}

/// The correction of a ring that is already in `points[begin, end)` at the end of the array:
/// it may be reversed in place, and a closing point may be appended.
void correctRingInPlace(Geo::Vector<Geo::Point> & points, size_t begin, bool is_exterior, RingCorrection correction)
{
    Geo::PointsView ring(points.data() + begin, points.size() - begin);
    const Geo::RingCorrection decision = correction == RingCorrection::Cartesian
        ? Geo::ringCorrection<Geo::Cartesian>(ring, is_exterior)
        : Geo::ringCorrection<Geo::Spherical>(ring, is_exterior);

    if (decision.append_first)
        points.push_back(points[begin]);
    if (decision.reverse)
        std::reverse(points.begin() + begin, points.end());
}

}

VectorWithMemoryTracking<Geo::Point> ColumnToPointsConverter::convert(ColumnPtr col)
{
    PointsOfColumn points(*col);
    VectorWithMemoryTracking<Geo::Point> answer(points.size);
    copyPoints(points, 0, points.size, answer.data());
    return answer;
}

VectorWithMemoryTracking<Geo::MultiPoint> ColumnToMultiPointsConverter::convert(ColumnPtr col)
{
    return convertSequences<Geo::MultiPoint>(col);
}

VectorWithMemoryTracking<Geo::LineString> ColumnToLineStringsConverter::convert(ColumnPtr col)
{
    return convertSequences<Geo::LineString>(col);
}

VectorWithMemoryTracking<Geo::Ring> ColumnToRingsConverter::convert(ColumnPtr col)
{
    return convertSequences<Geo::Ring>(col);
}

VectorWithMemoryTracking<Geo::MultiLineString> ColumnToMultiLineStringsConverter::convert(ColumnPtr col)
{
    const auto & array = typeid_cast<const ColumnArray &>(*col);
    const IColumn::Offsets & offsets = array.getOffsets();
    auto all_linestrings = ColumnToLineStringsConverter::convert(array.getDataPtr());

    VectorWithMemoryTracking<Geo::MultiLineString> answer(offsets.size());
    size_t prev_offset = 0;
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        answer[i].reserve(offsets[i] - prev_offset);
        for (size_t j = prev_offset; j < offsets[i]; ++j)
            answer[i].emplace_back(std::move(all_linestrings[j]));
        prev_offset = offsets[i];
    }
    return answer;
}

VectorWithMemoryTracking<Geo::Polygon> ColumnToPolygonsConverter::convert(ColumnPtr col)
{
    const auto & array = typeid_cast<const ColumnArray &>(*col);
    const IColumn::Offsets & offsets = array.getOffsets();
    auto all_rings = ColumnToRingsConverter::convert(array.getDataPtr());

    VectorWithMemoryTracking<Geo::Polygon> answer(offsets.size());
    size_t prev_offset = 0;
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        const size_t current_array_size = offsets[i] - prev_offset;
        if (current_array_size == 0)
            continue;

        answer[i].outer = std::move(all_rings[prev_offset]);
        answer[i].inners.reserve(current_array_size - 1);
        for (size_t j = prev_offset + 1; j < offsets[i]; ++j)
            answer[i].inners.emplace_back(std::move(all_rings[j]));
        prev_offset = offsets[i];
    }
    return answer;
}

VectorWithMemoryTracking<Geo::MultiPolygon> ColumnToMultiPolygonsConverter::convert(ColumnPtr col)
{
    const auto & array = typeid_cast<const ColumnArray &>(*col);
    const IColumn::Offsets & offsets = array.getOffsets();
    auto all_polygons = ColumnToPolygonsConverter::convert(array.getDataPtr());

    VectorWithMemoryTracking<Geo::MultiPolygon> answer(offsets.size());
    size_t prev_offset = 0;
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        answer[i].reserve(offsets[i] - prev_offset);
        for (size_t j = prev_offset; j < offsets[i]; ++j)
            answer[i].emplace_back(std::move(all_polygons[j]));
        prev_offset = offsets[i];
    }
    return answer;
}


ColumnGeometries::ColumnGeometries(const ColumnPtr & column, GeometryKind kind_, RingCorrection correction, size_t rows, bool check_finite)
    : kind(kind_)
{
    switch (kind)
    {
        case GeometryKind::Point:
        case GeometryKind::MultiPoint:
            dimension = Geo::Dimension::Pointlike;
            break;
        case GeometryKind::LineString:
        case GeometryKind::MultiLineString:
            dimension = Geo::Dimension::Linear;
            break;
        case GeometryKind::Ring:
        case GeometryKind::Polygon:
        case GeometryKind::MultiPolygon:
        case GeometryKind::Box:
            dimension = Geo::Dimension::Areal;
            break;
    }

    const IColumn * data = column.get();
    if (const auto * column_const = typeid_cast<const ColumnConst *>(data))
    {
        is_const = true;
        data = &column_const->getDataColumn();
        if (rows == 0)
        {
            /// One empty geometry, which nobody is going to ask for.
            row_parts.assign(2, 0);
            return;
        }
    }

    const size_t num_rows = data->size();
    row_parts.reserve(num_rows + 1);
    row_parts.push_back(0);

    const bool correct = correction != RingCorrection::None && isAreal(kind);

    /// The nesting of arrays above the points: the offsets from the outermost to the innermost.
    const IColumn::Offsets * polygon_offsets = nullptr; /// rows of a multi-polygon -> polygons
    const IColumn::Offsets * ring_offsets = nullptr;    /// polygons -> rings, or rows of a multi-line -> lines
    const IColumn::Offsets * point_offsets = nullptr;   /// rings / lines / point sets -> points
    const IColumn * points_column = data;

    auto descend = [&](const IColumn::Offsets *& offsets)
    {
        const auto & array = typeid_cast<const ColumnArray &>(*points_column);
        offsets = &array.getOffsets();
        points_column = &array.getData();
    };

    switch (kind)
    {
        case GeometryKind::Point:
            break;
        case GeometryKind::MultiPoint:
        case GeometryKind::LineString:
        case GeometryKind::Ring:
            descend(point_offsets);
            break;
        case GeometryKind::MultiLineString:
        case GeometryKind::Polygon:
            descend(ring_offsets);
            descend(point_offsets);
            break;
        case GeometryKind::MultiPolygon:
            descend(polygon_offsets);
            descend(ring_offsets);
            descend(point_offsets);
            break;
        case GeometryKind::Box:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A box is not a geometry data type");
    }

    PointsOfColumn source(*points_column);

    /// A corrected ring can get one more point. With the room reserved in advance the array is never reallocated,
    /// so the parts can point into it while it is being filled.
    const size_t num_sequences = point_offsets ? point_offsets->size() : 0;
    points.reserve(source.size + (correct ? num_sequences : 0));
    const Geo::Point * const points_begin = points.data();

    /// Copies the sequence of points number `sequence` (or the single point of a row) and adds a part for it.
    auto add_part = [&](size_t begin, size_t end, bool starts_polygon)
    {
        const size_t old_size = points.size();
        points.resize(old_size + (end - begin));
        copyPoints(source, begin, end, points.data() + old_size, check_finite);
        if (correct)
            correctRingInPlace(points, old_size, starts_polygon, correction);
        parts.push_back(Geo::Part{points_begin + old_size, points.size() - old_size, starts_polygon});
    };

    auto offset_at = [](const IColumn::Offsets & offsets, size_t i) -> size_t { return i == 0 ? 0 : offsets[i - 1]; };

    /// The rings of the polygon number `polygon`. A polygon without rings still is a polygon: it gets an empty exterior ring.
    auto add_polygon = [&](size_t polygon)
    {
        const size_t ring_begin = offset_at(*ring_offsets, polygon);
        const size_t ring_end = (*ring_offsets)[polygon];
        if (ring_begin == ring_end)
        {
            parts.push_back(Geo::Part{points_begin + points.size(), 0, true});
            return;
        }
        for (size_t ring = ring_begin; ring < ring_end; ++ring)
            add_part(offset_at(*point_offsets, ring), (*point_offsets)[ring], ring == ring_begin);
    };

    switch (kind)
    {
        case GeometryKind::Point:
            parts.reserve(num_rows);
            for (size_t row = 0; row < num_rows; ++row)
            {
                add_part(row, row + 1, false);
                row_parts.push_back(parts.size());
            }
            break;
        case GeometryKind::MultiPoint:
        case GeometryKind::LineString:
        case GeometryKind::Ring:
            parts.reserve(num_rows);
            for (size_t row = 0; row < num_rows; ++row)
            {
                add_part(offset_at(*point_offsets, row), (*point_offsets)[row], kind == GeometryKind::Ring);
                row_parts.push_back(parts.size());
            }
            break;
        case GeometryKind::MultiLineString:
            parts.reserve(num_sequences);
            for (size_t row = 0; row < num_rows; ++row)
            {
                for (size_t line = offset_at(*ring_offsets, row); line < (*ring_offsets)[row]; ++line)
                    add_part(offset_at(*point_offsets, line), (*point_offsets)[line], false);
                row_parts.push_back(parts.size());
            }
            break;
        case GeometryKind::Polygon:
            parts.reserve(num_sequences + num_rows);
            for (size_t row = 0; row < num_rows; ++row)
            {
                add_polygon(row);
                row_parts.push_back(parts.size());
            }
            break;
        case GeometryKind::MultiPolygon:
            parts.reserve(num_sequences + ring_offsets->size());
            for (size_t row = 0; row < num_rows; ++row)
            {
                for (size_t polygon = offset_at(*polygon_offsets, row); polygon < (*polygon_offsets)[row]; ++polygon)
                    add_polygon(polygon);
                row_parts.push_back(parts.size());
            }
            break;
        case GeometryKind::Box:
            break;
    }

    chassert(points.data() == points_begin);
}

}
