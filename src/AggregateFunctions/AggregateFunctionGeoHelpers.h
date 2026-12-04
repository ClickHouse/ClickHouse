#pragma once

#include <Core/Field.h>
#include <Common/Exception.h>
#include <Common/Geometry/Types.h>
#include <Common/Geometry/WKT.h>
#include <Common/NaNUtils.h>
#include <Functions/geometryFormatting.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <cmath>

/// Conversion of the values of the geo data types, given as `Field`, to the geometry types of `Common/Geometry`,
/// and the serialization of the states of the geo aggregate functions, which are stored as WKT of a `MultiPolygon`.

namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_PARSE_TEXT;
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

/// The state is the WKT of the multi-polygon, written as a string with its size.
inline void writeMultiPolygonState(const Geo::MultiPolygon & multi_polygon, WriteBuffer & buf)
{
    WriteBufferFromOwnString wkt;
    writeWKT(wkt, Geo::GeometryParts(multi_polygon), GeometryKind::MultiPolygon);
    writeStringBinary(wkt.str(), buf);
}

inline void readMultiPolygonState(Geo::MultiPolygon & multi_polygon, ReadBuffer & buf, const String & function_name)
{
    String wkt;
    readStringBinary(wkt, buf);

    try
    {
        Geo::readWKT(wkt, multi_polygon);
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::CANNOT_PARSE_TEXT)
            throw;
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Cannot deserialize the state of aggregate function {}: {}", function_name, e.message());
    }
}

}

}
