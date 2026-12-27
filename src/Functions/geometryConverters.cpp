#include <Functions/geometryConverters.h>

#include <Common/Exception.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/Measures.h>
#include <Common/NaNUtils.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <cmath>
#include <optional>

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

    /// A type error rather than a bad argument: a function that is called for a `Geometry` gets each of its alternatives,
    /// and the alternatives that the function does not take are told by this kind of error.
    if (isGeometryCollection(type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The geometry type GeometryCollection is not supported by this function");

    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Unknown geometry type {}", type->getName());
}

bool isGeometryCollection(const DataTypePtr & type)
{
    return type->getCustomName() && type->getCustomName()->getName() == DataTypeGeometryCollectionName().getName();
}

void checkGeometryArgumentIsGeometry(const DataTypePtr & type)
{
    getGeometryKind(type);
}

void checkGeometryArgumentIsAreal(GeometryKind kind, const String & function_name)
{
    for (const auto & [rejected, name] : {std::pair{GeometryKind::Point, "Point"}, std::pair{GeometryKind::LineString, "LineString"},
             std::pair{GeometryKind::MultiLineString, "MultiLineString"}, std::pair{GeometryKind::MultiPoint, "MultiPoint"}})
    {
        if (kind == rejected)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Any argument of function {} must not be {}", function_name, name);
    }
}

void checkGeometryArgumentsAreAreal(GeometryKind left, GeometryKind right, const String & function_name)
{
    checkGeometryArgumentIsAreal(left, function_name);
    checkGeometryArgumentIsAreal(right, function_name);
}

void checkGeometryArgumentIsNotPoint(GeometryKind kind, const String & function_name)
{
    if (kind == GeometryKind::Point)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Any argument of function {} must not be Point", function_name);
}

void checkGeometryArgumentsAreNotPoints(GeometryKind left, GeometryKind right, const String & function_name)
{
    checkGeometryArgumentIsNotPoint(left, function_name);
    checkGeometryArgumentIsNotPoint(right, function_name);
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
    IColumn::OffsetsView offsets = array.getOffsets();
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

/// The correction of a ring of `size` points at `ring`: it may be reversed in place, and a closing point may be appended
/// (there must be room for it). Returns the new number of points.
size_t correctRingInPlace(Geo::Point * ring, size_t size, bool is_exterior, RingCorrection correction)
{
    if (correction == RingCorrection::Close)
    {
        /// A ring of one or two points is left as is, as the other corrections do.
        if (size > 2 && !(ring[0].x == ring[size - 1].x && ring[0].y == ring[size - 1].y))
        {
            ring[size] = ring[0];
            ++size;
        }
        return size;
    }

    const Geo::PointsView view(ring, size);
    const Geo::RingCorrection decision = correction == RingCorrection::Cartesian
        ? Geo::ringCorrection<Geo::Cartesian>(view, is_exterior)
        : Geo::ringCorrection<Geo::Spherical>(view, is_exterior);

    if (decision.append_first)
    {
        ring[size] = ring[0];
        ++size;
    }
    if (decision.reverse)
        Geo::reverseWithInterrupt(ring, ring + size);
    return size;
}

/// Throws if a coordinate of a point of the column is NaN or infinite.
void checkPointsAreFinite(const PointsOfColumn & column)
{
    /// One pass with the check of all values combined into a single flag: the loop has no branches.
    bool all_finite = true;
    Geo::forEachIndexWithInterrupt(0, column.size, [&](size_t i)
    {
        if (!std::isfinite(column.x[i]) || !std::isfinite(column.y[i]))
            all_finite = false;
    });

    if (!all_finite)
    {
        for (size_t i = 0; i < column.size; ++i)
        {
            Geo::checkInterruptAtStep(i);
            if (!std::isfinite(column.x[i]) || !std::isfinite(column.y[i]))
                throwBadCoordinate(column.x[i], column.y[i]);
        }
    }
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
    IColumn::OffsetsView offsets = array.getOffsets();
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
    IColumn::OffsetsView offsets = array.getOffsets();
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
    IColumn::OffsetsView offsets = array.getOffsets();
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


ColumnGeometryCollections::ColumnGeometryCollections(const IColumn & column, RingCorrection correction, bool check_finite)
{
    const auto & column_array = typeid_cast<const ColumnArray &>(column);
    offsets = column_array.getOffsets();
    members = &typeid_cast<const ColumnVariant &>(column_array.getData());

    if (members->getNumVariants() != geometries.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Unexpected number of types of members of a geometry collection: {}", members->getNumVariants());

    for (size_t discriminator = 0; discriminator < geometries.size(); ++discriminator)
    {
        const auto & member_column = members->getVariantPtrByGlobalDiscriminator(discriminator);
        geometries[discriminator].emplace(
            member_column, geometry_collection_member_kinds[discriminator], correction, member_column->size(), check_finite);
    }
}

ColumnVariant::Discriminator ColumnGeometryCollections::discriminatorOf(size_t member) const
{
    const auto discriminator = members->globalDiscriminatorAt(member);
    if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A member of a geometry collection is NULL, which is not a geometry");
    return discriminator;
}

GeometryKind ColumnGeometryCollections::memberKind(size_t member) const
{
    return geometry_collection_member_kinds[discriminatorOf(member)];
}

Geo::GeometryView ColumnGeometryCollections::getMember(size_t member)
{
    return geometries[discriminatorOf(member)]->get(members->offsetAt(member));
}

ColumnGeometries::ColumnGeometries(
    const ColumnPtr & column, GeometryKind kind_, RingCorrection correction_, size_t rows, bool check_finite, bool skip_empty_rings_)
    : kind(kind_)
    , correction(isAreal(kind_) ? correction_ : RingCorrection::None)
    , skip_empty_rings(skip_empty_rings_)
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
            converted_row = 0;
            return;
        }
    }

    const IColumn * points_column = data;
    auto descend = [&](std::optional<IColumn::OffsetsView> & offsets)
    {
        const auto & array = typeid_cast<const ColumnArray &>(*points_column);
        offsets = array.getOffsets();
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

    const PointsOfColumn source(*points_column);
    x = source.x;
    y = source.y;

    /// All rows are checked before the first one is calculated, so that a query with a bad coordinate
    /// fails with this error whatever else is wrong with its other rows.
    if (check_finite)
        checkPointsAreFinite(source);

    /// A point is one part of one point in every row, so `get` only writes the coordinates of the row.
    if (kind == GeometryKind::Point)
    {
        points.resize(1);
        parts.push_back(Geo::Part{points.data(), 1, false});
    }

    /// A constant is converted now: it is needed for every row.
    if (is_const)
        convert(0);
}

void ColumnGeometries::convert(size_t row)
{
    auto offset_at = [](IColumn::OffsetsView offsets, size_t i) -> size_t { return i == 0 ? 0 : offsets[i - 1]; };

    /// The sequences of points (rings, lines, point sets) of the row, and its points.
    size_t sequence_begin = 0;
    size_t sequence_end = 0;
    size_t polygon_begin = 0;
    size_t polygon_end = 0;
    size_t point_begin = row;
    size_t point_end = row + 1;

    switch (kind)
    {
        case GeometryKind::Point:
            break;
        case GeometryKind::MultiPoint:
        case GeometryKind::LineString:
        case GeometryKind::Ring:
            sequence_begin = row;
            sequence_end = row + 1;
            break;
        case GeometryKind::MultiLineString:
        case GeometryKind::Polygon:
            polygon_begin = row;
            polygon_end = row + 1;
            sequence_begin = offset_at(*ring_offsets, row);
            sequence_end = (*ring_offsets)[row];
            break;
        case GeometryKind::MultiPolygon:
            polygon_begin = offset_at(*polygon_offsets, row);
            polygon_end = (*polygon_offsets)[row];
            sequence_begin = offset_at(*ring_offsets, polygon_begin);
            sequence_end = offset_at(*ring_offsets, polygon_end);
            break;
        case GeometryKind::Box:
            break;
    }

    if (point_offsets)
    {
        point_begin = offset_at(*point_offsets, sequence_begin);
        point_end = offset_at(*point_offsets, sequence_end);
    }

    const bool correct = correction != RingCorrection::None;

    /// A corrected ring can get one more point. The array only grows, and its elements are overwritten below.
    const size_t max_points = (point_end - point_begin) + (correct ? sequence_end - sequence_begin : 0);
    if (points.size() < max_points)
    {
        /// What the array holds is not needed, so it is not copied to the new memory.
        if (points.capacity() < max_points)
            points.clear();
        Geo::resizeWithInterrupt(points, max_points);
    }
    Geo::Point * const out = points.data();
    size_t used = 0;

    parts.clear();

    /// Copies the points `[begin, end)` of the column and adds a part for them.
    auto add_part = [&](size_t begin, size_t end, bool starts_polygon)
    {
        Geo::Point * const part = out + used;
        size_t size = end - begin;
        /// A geometry can have millions of parts, and a part can have millions of points: a part is a step,
        /// and the points of a long part are copied in blocks, with a look at the query between them.
        Geo::checkInterrupt();
        for (size_t block_begin = 0; block_begin < size; block_begin += Geo::interrupt_period)
        {
            const size_t block_end = std::min(size, block_begin + Geo::interrupt_period);
            for (size_t i = block_begin; i < block_end; ++i)
                part[i] = Geo::Point(x[begin + i], y[begin + i]);
            Geo::checkInterruptAfterPass(block_end - block_begin);
        }
        if (correct)
            size = correctRingInPlace(part, size, starts_polygon, correction);
        parts.push_back(Geo::Part{part, size, starts_polygon});
        used += size;
    };

    /// The rings of the polygon number `polygon`. With `skip_empty_rings`, a ring without points is left out, and
    /// the first ring that has points is the exterior one. A polygon without rings still is a polygon: it gets an empty
    /// exterior ring.
    auto add_polygon = [&](size_t polygon)
    {
        const size_t ring_begin = offset_at(*ring_offsets, polygon);
        const size_t ring_end = (*ring_offsets)[polygon];
        bool has_ring = false;
        for (size_t ring = ring_begin; ring < ring_end; ++ring)
        {
            const size_t begin = offset_at(*point_offsets, ring);
            const size_t end = (*point_offsets)[ring];
            if (skip_empty_rings && begin == end)
                continue;
            add_part(begin, end, !has_ring);
            has_ring = true;
        }
        if (!has_ring)
            parts.push_back(Geo::Part{out + used, 0, true});
    };

    switch (kind)
    {
        case GeometryKind::Point:
            add_part(row, row + 1, false);
            break;
        case GeometryKind::MultiPoint:
        case GeometryKind::LineString:
        case GeometryKind::Ring:
            add_part(point_begin, point_end, kind == GeometryKind::Ring);
            break;
        case GeometryKind::MultiLineString:
            for (size_t line = sequence_begin; line < sequence_end; ++line)
                add_part(offset_at(*point_offsets, line), (*point_offsets)[line], false);
            break;
        case GeometryKind::Polygon:
            add_polygon(row);
            break;
        case GeometryKind::MultiPolygon:
            for (size_t polygon = polygon_begin; polygon < polygon_end; ++polygon)
                add_polygon(polygon);
            break;
        case GeometryKind::Box:
            break;
    }

    chassert(used <= max_points);
    converted_row = row;
}

}
