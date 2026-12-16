#pragma once

#include <Core/Field.h>
#include <Common/Exception.h>
#include <Common/Geometry/Types.h>
#include <Common/NaNUtils.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <cmath>

/// Conversion of the values of the geo data types, given as `Field`, to the geometry types of `Common/Geometry`,
/// and the serialization of the states of the geo aggregate functions, which are stored as a `MultiPolygon`.

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int INCORRECT_DATA;
}

namespace GeoAggregate
{

inline Geo::Point getPointFromField(const Field & field)
{
    const auto & point = field.safeGet<Tuple>();
    auto x = point.at(0).safeGet<Float64>();
    auto y = point.at(1).safeGet<Float64>();

    /// The overlay and hull algorithms have no defined behavior for NaN and infinite coordinates.
    /// The scalar geo functions reject them with the same error code and messages.
    if (isNaN(x) || isNaN(y))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Point's component must not be NaN");

    if (std::isinf(x) || std::isinf(y))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Point's component must not be infinite");

    return {x, y};
}

/// The points of a `MultiPoint`, `LineString` or `Ring`.
template <typename Points>
Points getPointsFromField(const Field & field)
{
    Points points;
    const auto & array = field.safeGet<Array>();
    points.reserve(array.size());
    for (const auto & tuple : array)
        points.push_back(getPointFromField(tuple));
    return points;
}

inline Geo::MultiLineString getMultiLineStringFromField(const Field & field)
{
    Geo::MultiLineString multi_line_string;
    const auto & array = field.safeGet<Array>();
    multi_line_string.reserve(array.size());
    for (const auto & line : array)
        multi_line_string.push_back(getPointsFromField<Geo::LineString>(line));
    return multi_line_string;
}

inline Geo::Polygon getPolygonFromField(const Field & field)
{
    Geo::Polygon polygon;
    const auto & array = field.safeGet<Array>();
    for (size_t i = 0; i < array.size(); ++i)
    {
        if (i == 0)
            polygon.outer = getPointsFromField<Geo::Ring>(array[i]);
        else
            polygon.inners.push_back(getPointsFromField<Geo::Ring>(array[i]));
    }
    return polygon;
}

inline Geo::MultiPolygon getMultiPolygonFromField(const Field & field)
{
    Geo::MultiPolygon multi_polygon;
    const auto & array = field.safeGet<Array>();
    multi_polygon.reserve(array.size());
    for (const auto & polygon : array)
        multi_polygon.push_back(getPolygonFromField(polygon));
    return multi_polygon;
}

/// The state is the multi-polygon in binary: the number of polygons, and for each polygon its exterior ring
/// and the number of interior rings followed by them. A ring is the number of points followed by the coordinates
/// of the points as little-endian `Float64`. The binary form reproduces every coordinate exactly
/// (unlike the decimal text, which cannot represent some subnormal numbers in a way the WKT reader accepts).

/// A sanity limit for the sizes read from a state, to not allocate memory for a corrupted size.
constexpr UInt64 MAX_STATE_ELEMENTS = 1ULL << 32;

inline void writeRingState(const Geo::Ring & ring, WriteBuffer & buf)
{
    writeVarUInt(ring.size(), buf);
    for (const auto & point : ring)
    {
        writeBinaryLittleEndian(point.x, buf);
        writeBinaryLittleEndian(point.y, buf);
    }
}

inline void writeMultiPolygonState(const Geo::MultiPolygon & multi_polygon, WriteBuffer & buf)
{
    writeVarUInt(multi_polygon.size(), buf);
    for (const auto & polygon : multi_polygon)
    {
        writeRingState(polygon.outer, buf);
        writeVarUInt(polygon.inners.size(), buf);
        for (const auto & inner : polygon.inners)
            writeRingState(inner, buf);
    }
}

inline UInt64 readStateSize(ReadBuffer & buf, const String & function_name)
{
    UInt64 size = 0;
    readVarUInt(size, buf);
    if (size > MAX_STATE_ELEMENTS)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Cannot deserialize the state of aggregate function {}: the size {} is too large",
            function_name, size);
    return size;
}

inline void readRingState(Geo::Ring & ring, ReadBuffer & buf, const String & function_name)
{
    UInt64 size = readStateSize(buf, function_name);
    ring.clear();
    /// The memory is allocated as the points are read, so a corrupted size fails at the end of the buffer instead.
    for (UInt64 i = 0; i < size; ++i)
    {
        Float64 x = 0;
        Float64 y = 0;
        readBinaryLittleEndian(x, buf);
        readBinaryLittleEndian(y, buf);
        if (!std::isfinite(x) || !std::isfinite(y))
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize the state of aggregate function {}: a coordinate is not finite",
                function_name);
        ring.emplace_back(x, y);
    }
}

inline void readMultiPolygonState(Geo::MultiPolygon & multi_polygon, ReadBuffer & buf, const String & function_name)
{
    UInt64 num_polygons = readStateSize(buf, function_name);
    multi_polygon.clear();
    for (UInt64 i = 0; i < num_polygons; ++i)
    {
        Geo::Polygon & polygon = multi_polygon.emplace_back();
        readRingState(polygon.outer, buf, function_name);
        UInt64 num_inners = readStateSize(buf, function_name);
        for (UInt64 j = 0; j < num_inners; ++j)
            readRingState(polygon.inners.emplace_back(), buf, function_name);
    }
}

}

}
