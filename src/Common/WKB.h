#pragma once

#include <variant>
#include <vector>

#include <IO/ReadBuffer.h>
#include <Common/Geometry/Types.h>
#include <Core/Field.h>
#include <IO/WriteBuffer.h>

namespace DB
{

class IColumn;

enum class WKBGeometry : UInt32
{
    Point = 1,
    LineString = 2,
    Polygon = 3,
    MultiPoint = 4,
    MultiLineString = 5,
    MultiPolygon = 6,
    GeometryCollection = 7,
};

/// New alternatives are appended at the end: there is code that depends on the indices.
using GeometricObject = std::variant<
    Geo::Point,
    Geo::LineString,
    Geo::MultiLineString,
    Geo::Polygon,
    Geo::MultiPolygon,
    Geo::MultiPoint,
    Geo::GeometryCollection>;

/// Hard limit on WKB element counts that cannot be overridden by settings.
static constexpr UInt32 MAX_WKB_GEOMETRY_ELEMENTS_HARD_LIMIT = 100'000'000;

/// Documentation about WKB format: https://libgeos.org/specifications/wkb/
/// max_element_count limits the number of points/rings/polygons/members per geometry element.
/// Use 0 for the hard-coded limit (100 million).
/// A geometry collection is returned flat: the members of a nested collection are put in its place,
/// and the limit applies to the number of members of the result as well.
/// The nesting of collections is limited by `Geo::MAX_GEOMETRY_COLLECTION_NESTING_DEPTH`.
GeometricObject parseWKBFormat(ReadBuffer & in_buffer, UInt32 max_element_count = 0);

struct IWKBTransform
{
    virtual String dumpObject(const Field & geo_object) = 0;

    /// Writes the value of a row of a column of the geometry type of the transform.
    /// By default, through a `Field`. But a `Field` of a geometry collection does not tell the types of the members,
    /// so the callers that can get a collection use this method.
    virtual String dumpObject(const IColumn & column, size_t row_num);

    virtual ~IWKBTransform() = default;
};

struct WKBPointTransform : public IWKBTransform
{
    static constexpr const char * name = "Point";
    static constexpr WKBGeometry geometry_type = WKBGeometry::Point;

    String dumpObject(const Field & geo_object) override;
    static void dumpPointImpl(const Field & geo_object, WriteBuffer & buf);
};

struct WKBLineStringTransform : public IWKBTransform
{
    static constexpr const char * name = "LineString";
    static constexpr WKBGeometry geometry_type = WKBGeometry::LineString;

    String dumpObject(const Field & geo_object) override;
};

struct WKBPolygonTransform : public IWKBTransform
{
    static constexpr const char * name = "Polygon";
    static constexpr WKBGeometry geometry_type = WKBGeometry::Polygon;

    String dumpObject(const Field & geo_object) override;
};

struct WKBMultiPointTransform : public IWKBTransform
{
    static constexpr const char * name = "MultiPoint";
    static constexpr WKBGeometry geometry_type = WKBGeometry::MultiPoint;

    String dumpObject(const Field & geo_object) override;
};

struct WKBMultiLineStringTransform : public IWKBTransform
{
    static constexpr const char * name = "MultiLineString";
    static constexpr WKBGeometry geometry_type = WKBGeometry::MultiLineString;

    String dumpObject(const Field & geo_object) override;
};

struct WKBMultiPolygonTransform : public IWKBTransform
{
    static constexpr const char * name = "MultiPolygon";
    static constexpr WKBGeometry geometry_type = WKBGeometry::MultiPolygon;

    String dumpObject(const Field & geo_object) override;
};

struct WKBGeometryCollectionTransform : public IWKBTransform
{
    static constexpr const char * name = "GeometryCollection";
    static constexpr WKBGeometry geometry_type = WKBGeometry::GeometryCollection;

    using IWKBTransform::dumpObject;

    /// Not supported: the types of the members are not known.
    [[noreturn]] String dumpObject(const Field & geo_object) override;
    String dumpObject(const IColumn & column, size_t row_num) override;
};


}
