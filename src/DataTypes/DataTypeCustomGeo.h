#pragma once

#include <DataTypes/DataTypeCustom.h>
#include <base/types.h>

namespace DB
{

/// The global discriminators of the alternatives of the `Geometry` type.
/// They are persisted in data, so a new geo type is appended at the end, see `registerDataTypeDomainGeo`.
enum class GeometryDiscriminator : UInt8
{
    LineString = 0,
    MultiLineString = 1,
    MultiPolygon = 2,
    Point = 3,
    Polygon = 4,
    Ring = 5,
    MultiPoint = 6,
    GeometryCollection = 7,
};

/// The discriminators of the members of the `GeometryCollection` type: the alternatives of its element type.
/// They are persisted in data as well. The order is the order of the names, which is the order of a `Variant`
/// of these types written by hand, so the element type is the same as `Variant(LineString, ..., Polygon)`.
/// A new kind of member is appended at the end.
enum class GeometryCollectionMemberDiscriminator : UInt8
{
    LineString = 0,
    MultiLineString = 1,
    MultiPoint = 2,
    MultiPolygon = 3,
    Point = 4,
    Polygon = 5,
};

inline constexpr size_t GEOMETRY_COLLECTION_NUM_MEMBER_TYPES = 6;

class IDataType;

/// True for the `GeometryCollection` type (by its name: an array of the same structure without the name is not one).
bool isGeometryCollectionType(const IDataType & type);

/// True if the values of the type have the structure of a member of a `GeometryCollection`: a point (a tuple of two `Float64`)
/// or up to three levels of arrays of points. These are the geo types but the collection itself, `Ring` included,
/// and the same types without the names. A `GeometryCollection` accepts every text that such a type accepts.
bool hasStructureOfGeometryCollectionMember(const IDataType & type);

/// True for the type of the members of a `GeometryCollection`:
/// `Variant(LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon)` of the named geo types.
bool isGeometryCollectionMemberType(const IDataType & type);

class DataTypePointName : public DataTypeCustomFixedName
{
public:
    DataTypePointName() : DataTypeCustomFixedName("Point") {}
};

class DataTypeMultiPointName : public DataTypeCustomFixedName
{
public:
    DataTypeMultiPointName() : DataTypeCustomFixedName("MultiPoint") {}
};

class DataTypeLineStringName : public DataTypeCustomFixedName
{
public:
    DataTypeLineStringName() : DataTypeCustomFixedName("LineString") {}
};

class DataTypeMultiLineStringName : public DataTypeCustomFixedName
{
public:
    DataTypeMultiLineStringName() : DataTypeCustomFixedName("MultiLineString") {}
};

class DataTypeRingName : public DataTypeCustomFixedName
{
public:
    DataTypeRingName() : DataTypeCustomFixedName("Ring") {}
};

class DataTypePolygonName : public DataTypeCustomFixedName
{
public:
    DataTypePolygonName() : DataTypeCustomFixedName("Polygon") {}
};

class DataTypeMultiPolygonName : public DataTypeCustomFixedName
{
public:
    DataTypeMultiPolygonName() : DataTypeCustomFixedName("MultiPolygon") {}
};

class DataTypeGeometryCollectionName : public DataTypeCustomFixedName
{
public:
    DataTypeGeometryCollectionName() : DataTypeCustomFixedName("GeometryCollection") {}
};

class DataTypeGeometryName : public DataTypeCustomFixedName
{
public:
    DataTypeGeometryName() : DataTypeCustomFixedName("Geometry") {}
};

bool isGeoDataTypeCustomName(std::string_view name);
bool isGeoDataType(const IDataType & type);

/// True if at some position of the two types (looking through `Nullable`, `Array`, `Tuple` and `Map`)
/// both of them have Geo types with different names, e.g. `Array(LineString)` and `Array(Ring)`.
/// Such types can be structurally equal, but they hold different kinds of geometries.
bool haveDistinctGeoTypesAtSamePosition(const IDataType & lhs, const IDataType & rhs);

}
